"""
Nasdaq-100 DCA Discipline - VXN + NDX + Forward PE Data Proxy Backend
====================================================================
数据源：
  VXN: CBOE 官方  https://cdn.cboe.com/api/global/us_indices/daily_prices/VXN_History.csv
  NDX: NASDAQ 官方 API（优先） / FRED NASDAQ100（降级） (用于计算回撤)
  Forward PE: History of Market  https://historyofmarket.com/api/ndx/forward-pe.json

规则版本：v5.0 (2026-12-11)

Endpoints:
  GET /health              — 健康检查
  GET /vxn/current         — 最新 VXN 收盘值
  GET /vxn/history?days=N  — 历史 VXN 收盘数据
  GET /vxn/range?from=YYYY-MM-DD&to=YYYY-MM-DD
  GET /vxn/drawdown        — 当前回撤数据（52周滚动最高点）
  GET /vxn/tier            — 当前档位判断 + 判断依据（含 Forward PE 估值）
  GET /vxn/forward-pe      — 最新 Forward PE + 10年历史分位数
"""

from datetime import datetime, timedelta, date
import csv
import io
import json
import logging
import os
import time as _time

import httpx
from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware

# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------
app = FastAPI(
    title="NasdaqDCA VXN + Tier Proxy",
    description="VXN data + NDX drawdown + Forward PE + tier determination for Nasdaq-100 DCA discipline",
    version="5.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
VXN_SYMBOL = "^VXN"
NDX_SYMBOL = "^NDX"

CBOE_VXN_URL = "https://cdn.cboe.com/api/global/us_indices/daily_prices/VXN_History.csv"
FORWARD_PE_URL = "https://historyofmarket.com/api/ndx/forward-pe.json"

USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

# 缓存 TTL
CACHE_TTL = 600  # 10 分钟
FORWARD_PE_CACHE_TTL = 3600  # 1 小时（Forward PE 每周更新）

# 冷静期状态文件路径
COOLDOWN_STATE_FILE = os.path.join(os.path.dirname(__file__), "cooldown_state.json")

# ---------------------------------------------------------------------------
# Tier v5.0 规则常量
# ---------------------------------------------------------------------------
# 第一档进入
TIER1_ENTRY_DRAWDOWN = 19.0         # 回撤 ≥ 19%（正常门槛）
# 第一档退出
TIER1_EXIT_DRAWDOWN = 5.0           # 路径 A: 回撤 ≤ 5%（回撤恢复至 5% 以内）
TIER1_EXIT_VXN = 25.0               # 路径 B: VXN ≤ 25
TIER1_EXIT_VXN_DAYS = 3             # 路径 B: 连续 3 天
# 冷静期
COOLDOWN_DAYS = 5                   # 退出后 5 个交易日
# 短期再入
REENTRY_WINDOW_DAYS = 20            # 冷静期结束后 20 个交易日内
REENTRY_DRAWDOWN_HIGHER = 21.0      # 门槛提高到 21%
# 第三档
TIER3_ENTRY_VXN = 25.0              # VXN < 25 连续 3 天
TIER3_ENTRY_DAYS = 3
TIER3_ENTRY_DRAWDOWN = 3.0          # 回撤 ≤ 3%
TIER3_ENTRY_PE_PERCENTILE = 80.0    # Forward PE > 80% 分位数（进入）
TIER3_EXIT_PE_PERCENTILE = 75.0     # Forward PE ≤ 75% 分位数（退出）
TIER3_EXIT_VXN = 27.0               # VXN > 27 连续 3 天
TIER3_EXIT_DAYS = 3
TIER3_EXIT_DRAWDOWN = 5.0           # 回撤 > 5%

# ---------------------------------------------------------------------------
# Cache
# ---------------------------------------------------------------------------
_cache: dict = {
    "vxn": {"data": None, "ts": None},
    "ndx": {"data": None, "ts": None, "source": None},
    "forward_pe": {"data": None, "ts": None},
}


def _is_stale(cache_key: str, ttl: int = CACHE_TTL) -> bool:
    entry = _cache[cache_key]
    if entry["data"] is None or entry["ts"] is None:
        return True
    return (datetime.utcnow() - entry["ts"]).total_seconds() > ttl


# ---------------------------------------------------------------------------
# VXN data (CBOE)
# ---------------------------------------------------------------------------

def _fetch_vxn() -> list[dict]:
    """从 CBOE 拉取 VXN 全量历史，返回记录列表（日期升序）"""
    headers = {"User-Agent": USER_AGENT, "Accept": "text/csv,*/*"}
    resp = httpx.get(CBOE_VXN_URL, headers=headers, timeout=30.0, follow_redirects=True)
    resp.raise_for_status()

    reader = csv.DictReader(io.StringIO(resp.text))
    records = []
    for row in reader:
        try:
            close = float(row.get("CLOSE") or 0)
            if close <= 0:
                continue
            dt = datetime.strptime(row["DATE"], "%m/%d/%Y")
            records.append({
                "date": dt.strftime("%Y-%m-%d"),
                "close": round(close, 2),
                "open": round(float(row["OPEN"]), 2) if row.get("OPEN") else None,
                "high": round(float(row["HIGH"]), 2) if row.get("HIGH") else None,
                "low": round(float(row["LOW"]), 2) if row.get("LOW") else None,
            })
        except (ValueError, KeyError, TypeError):
            continue

    if not records:
        raise HTTPException(status_code=502, detail="CBOE VXN 数据为空或解析失败")

    return records


def _get_vxn() -> list[dict]:
    if _is_stale("vxn"):
        logger.info("缓存过期，重新获取 CBOE VXN...")
        _cache["vxn"]["data"] = _fetch_vxn()
        _cache["vxn"]["ts"] = datetime.utcnow()
    return _cache["vxn"]["data"]


# ---------------------------------------------------------------------------
# NDX data (NASDAQ 官方 API)
# ---------------------------------------------------------------------------

NASDAQ_NDX_URL = "https://api.nasdaq.com/api/quote/NDX/historical"
NASDAQ_NDX_INFO_URL = "https://api.nasdaq.com/api/quote/NDX/info"
FRED_NDX_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=NASDAQ100"


def _parse_nasdaq_price(raw: str) -> float:
    """解析 NASDAQ API 价格字符串，如 '$25,028.98' → 25028.98"""
    return float(raw.replace("$", "").replace(",", ""))


def _fetch_ndx_realtime() -> dict | None:
    """从 NASDAQ info API 获取最新价格。"""
    try:
        headers = {
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
            "Referer": "https://www.nasdaq.com/",
        }
        resp = httpx.get(
            NASDAQ_NDX_INFO_URL,
            params={"assetclass": "index"},
            headers=headers,
            timeout=15.0,
            follow_redirects=True,
        )
        resp.raise_for_status()

        primary = resp.json().get("data", {}).get("primaryData", {})
        price_str = primary.get("lastSalePrice", "")
        date_str = primary.get("lastTradeTimestamp", "")

        if not price_str or not date_str:
            logger.warning("NASDAQ info API 返回空价格或日期")
            return None

        price = _parse_nasdaq_price(price_str)
        if price <= 0:
            return None

        dt = datetime.strptime(date_str, "%b %d, %Y")
        return {"date": dt.strftime("%Y-%m-%d"), "close": round(price, 2)}

    except Exception as e:
        logger.warning(f"NASDAQ 实时价格获取失败（降级到历史数据）: {e}")
        return None


def _fetch_ndx_nasdaq() -> list[dict]:
    """从 NASDAQ 官方 API 拉取 NDX 最近 2 年日线数据。"""
    today = date.today()
    two_years_ago = today - timedelta(days=730)

    params = {
        "assetclass": "index",
        "fromdate": two_years_ago.strftime("%Y-%m-%d"),
        "limit": 520,
        "todate": today.strftime("%Y-%m-%d"),
    }
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json",
        "Referer": "https://www.nasdaq.com/",
    }

    logger.info("从 NASDAQ 官方 API 获取 NDX 数据...")
    resp = httpx.get(NASDAQ_NDX_URL, params=params, headers=headers, timeout=30.0, follow_redirects=True)
    resp.raise_for_status()

    body = resp.json()
    if body.get("status", {}).get("rCode") != 200:
        raise HTTPException(status_code=502, detail=f"NASDAQ API 返回异常: {body}")

    rows = body.get("data", {}).get("tradesTable", {}).get("rows", [])
    if not rows:
        raise HTTPException(status_code=502, detail="NASDAQ NDX 数据为空")

    records = []
    for row in rows:
        try:
            close = _parse_nasdaq_price(row["close"])
            if close <= 0:
                continue
            dt = datetime.strptime(row["date"], "%m/%d/%Y")
            records.append({
                "date": dt.strftime("%Y-%m-%d"),
                "close": close,
                "open": _parse_nasdaq_price(row["open"]) if row.get("open") and row["open"] != "N/A" else None,
                "high": _parse_nasdaq_price(row["high"]) if row.get("high") and row["high"] != "N/A" else None,
                "low": _parse_nasdaq_price(row["low"]) if row.get("low") and row["low"] != "N/A" else None,
            })
        except (ValueError, KeyError, TypeError) as e:
            logger.warning(f"跳过无法解析的 NDX 记录: {row.get('date', '?')} — {e}")
            continue

    if not records:
        raise HTTPException(status_code=502, detail="NASDAQ NDX 数据解析后为空")

    records.sort(key=lambda r: r["date"])

    # 合并实时价格
    try:
        realtime = _fetch_ndx_realtime()
        if realtime and realtime["close"] > 0:
            latest_hist_date = records[-1]["date"] if records else ""
            if realtime["date"] > latest_hist_date:
                records.append({
                    "date": realtime["date"],
                    "close": realtime["close"],
                    "open": None,
                    "high": None,
                    "low": None,
                })
                logger.info(f"NDX 实时价格已合并: {realtime['date']} = {realtime['close']}")
    except Exception as e:
        logger.warning(f"NDX 实时价格合并失败: {e}")

    logger.info(f"NDX 数据获取成功(NASDAQ): {len(records)} 条记录 ({records[0]['date']} ~ {records[-1]['date']})")
    return records


def _fetch_ndx_fred() -> list[dict]:
    """从 FRED 拉取 NASDAQ100 历史数据作为降级方案。"""
    headers = {"User-Agent": USER_AGENT, "Accept": "text/csv,*/*"}
    logger.info("从 FRED 获取 NASDAQ100 数据（降级方案）...")
    resp = httpx.get(FRED_NDX_URL, headers=headers, timeout=30.0, follow_redirects=True)
    resp.raise_for_status()

    reader = csv.DictReader(io.StringIO(resp.text))
    records = []
    for row in reader:
        try:
            close = float(row.get("NASDAQ100") or 0)
            if close <= 0:
                continue
            dt = datetime.strptime(row["observation_date"], "%Y-%m-%d")
            records.append({
                "date": dt.strftime("%Y-%m-%d"),
                "close": round(close, 2),
                "open": None,
                "high": None,
                "low": None,
            })
        except (ValueError, KeyError, TypeError):
            continue

    if not records:
        raise HTTPException(status_code=502, detail="FRED NASDAQ100 数据为空或解析失败")

    records.sort(key=lambda r: r["date"])
    logger.info(f"NDX 数据获取成功(FRED): {len(records)} 条记录 ({records[0]['date']} ~ {records[-1]['date']})")
    return records


def _fetch_ndx() -> list[dict]:
    """获取 NDX 日线数据：优先 NASDAQ 官方，失败降级 FRED。"""
    try:
        records = _fetch_ndx_nasdaq()
        _cache["ndx"]["source"] = "NASDAQ (实时)"
        return records
    except Exception as e:
        logger.warning(f"NASDAQ API 获取失败，降级到 FRED: {e}")

    try:
        records = _fetch_ndx_fred()
        _cache["ndx"]["source"] = "FRED"
        return records
    except Exception as e:
        logger.error(f"FRED 数据源也失败: {e}")
        raise HTTPException(status_code=502, detail=f"NDX 数据源全部失败: {e}")


def _get_ndx() -> list[dict]:
    if _is_stale("ndx"):
        logger.info("缓存过期，重新获取 NDX 数据...")
        _cache["ndx"]["data"] = _fetch_ndx()
        _cache["ndx"]["ts"] = datetime.utcnow()
    return _cache["ndx"]["data"]


# ---------------------------------------------------------------------------
# Forward PE data (History of Market)
# ---------------------------------------------------------------------------

def _fetch_forward_pe() -> dict:
    """
    从 History of Market 获取 Nasdaq-100 Forward PE 数据。
    返回:
      - current_forward_pe: 最新 Forward PE 值
      - current_forward_pe_date: 数据日期
      - current_forward_pe_source: 数据来源
      - history: 历史 Forward PE 记录列表 [{date, value}, ...]
      - percentile_10y: 10 年历史分位数
      - data_available: 数据是否可用
      - history_years: 历史数据覆盖年数
    """
    try:
        headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
        resp = httpx.get(FORWARD_PE_URL, headers=headers, timeout=30.0, follow_redirects=True)
        resp.raise_for_status()
        data = resp.json()

        # 获取最新 Forward PE（优先 forwardOwn，其次 current.forwardOwn）
        current_fp = data.get("current", {})
        forward_own_val = current_fp.get("forwardOwn")
        forward_hist_val = current_fp.get("forward")

        # forward 历史数组
        forward_history = data.get("forward", [])
        if not forward_history or len(forward_history) < 100:
            return {
                "current_forward_pe": forward_own_val,
                "current_forward_pe_date": data.get("updated"),
                "current_forward_pe_source": "History of Market (forwardOwn)",
                "history": [],
                "percentile_10y": None,
                "data_available": False,
                "error": "历史数据不足，无法计算 10 年分位数",
                "history_years": 0,
            }

        # 使用 forwardOwn 作为最新值（如果有），否则用 forward 最新值
        if forward_own_val is not None and forward_own_val > 0:
            latest_pe = forward_own_val
            latest_date = data.get("updated", "unknown")
            source_note = "History of Market (forwardOwn)"
        elif forward_hist_val is not None and forward_hist_val > 0:
            latest_pe = forward_hist_val
            latest_date = forward_history[-1]["date"] if forward_history else "unknown"
            source_note = "History of Market (forward)"
        else:
            return {
                "current_forward_pe": None,
                "current_forward_pe_date": None,
                "current_forward_pe_source": "History of Market",
                "history": [],
                "percentile_10y": None,
                "data_available": False,
                "error": "无法获取最新 Forward PE 值",
                "history_years": len(forward_history) // 52,
            }

        # 计算 10 年滚动历史分位数
        # 使用 forward 数组（有完整 25 年历史），计算滚动 10 年窗口
        now = datetime.utcnow().date()
        ten_years_ago = now - timedelta(days=365 * 10)

        # 筛选 10 年内的数据
        window = [r for r in forward_history if r["date"] >= ten_years_ago.isoformat()]
        if len(window) < 100:
            return {
                "current_forward_pe": latest_pe,
                "current_forward_pe_date": latest_date,
                "current_forward_pe_source": source_note,
                "history": window,
                "percentile_10y": None,
                "data_available": True,
                "error": f"10 年窗口内仅 {len(window)} 条数据，不足以计算可靠分位数",
                "history_years": round(len(window) / 52, 1),
            }

        # 经验分布百分位数：当前 PE 在历史样本中排第几
        hist_values = [r["value"] for r in window]
        hist_values.sort()

        # 百分位数 = (小于当前值的样本数) / 总样本数 * 100
        count_below = sum(1 for v in hist_values if v < latest_pe)
        percentile = (count_below / len(hist_values)) * 100

        return {
            "current_forward_pe": latest_pe,
            "current_forward_pe_date": latest_date,
            "current_forward_pe_source": source_note,
            "history": window,
            "percentile_10y": round(percentile, 2),
            "data_available": True,
            "error": None,
            "history_years": round(len(window) / 52, 1),
            "history_sample_count": len(window),
            "history_range": f"{window[0]['date']} ~ {window[-1]['date']}",
        }

    except Exception as e:
        logger.error(f"Forward PE 数据获取失败: {e}")
        return {
            "current_forward_pe": None,
            "current_forward_pe_date": None,
            "current_forward_pe_source": "History of Market",
            "history": [],
            "percentile_10y": None,
            "data_available": False,
            "error": f"数据源访问失败: {str(e)}",
            "history_years": 0,
        }


def _get_forward_pe() -> dict:
    if _is_stale("forward_pe", FORWARD_PE_CACHE_TTL):
        logger.info("Forward PE 缓存过期，重新获取...")
        _cache["forward_pe"]["data"] = _fetch_forward_pe()
        _cache["forward_pe"]["ts"] = datetime.utcnow()
    return _cache["forward_pe"]["data"]


# ---------------------------------------------------------------------------
# Drawdown calculation
# ---------------------------------------------------------------------------

def _calculate_drawdown(ndx_records: list[dict]) -> dict:
    """计算滚动 52 周（365 天）回撤。"""
    today = date.today()
    cutoff = today - timedelta(days=365)

    window = [r for r in ndx_records if r["date"] >= cutoff.isoformat()]
    if not window:
        raise HTTPException(status_code=502, detail="52 周窗口内无 NDX 数据")

    high_record = max(window, key=lambda r: r["close"])
    current = window[-1]

    drawdown = (current["close"] - high_record["close"]) / high_record["close"] * 100

    return {
        "current_price": current["close"],
        "current_date": current["date"],
        "high_52w": high_record["close"],
        "high_52w_date": high_record["date"],
        "drawdown_pct": round(drawdown, 2),   # 负数 = 下跌
        "drawdown_abs": round(abs(drawdown), 2),  # 正数绝对值
    }


# ---------------------------------------------------------------------------
# Consecutive days helpers
# ---------------------------------------------------------------------------

def _count_consecutive_below(records: list[dict], threshold: float) -> int:
    """从最新一天往回数，连续低于阈值的交易天数"""
    count = 0
    for r in reversed(records):
        if r["close"] <= threshold:
            count += 1
        else:
            break
    return count


def _count_consecutive_above(records: list[dict], threshold: float) -> int:
    """从最新一天往回数，连续高于阈值的交易天数"""
    count = 0
    for r in reversed(records):
        if r["close"] > threshold:
            count += 1
        else:
            break
    return count


# ---------------------------------------------------------------------------
# Cooldown state persistence
# ---------------------------------------------------------------------------

def _load_cooldown_state() -> dict:
    """加载冷静期状态（v5.0 扩展：增加 tier3 state 持久化）"""
    default = {
        "in_cooldown": False,
        "cooldown_start_date": None,
        "cooldown_start_trading_day": 0,
        "last_tier1_exit_date": None,
        "last_tier1_exit_trading_day": 0,
        # v5.0 新增：第三档状态持久化
        "in_tier3": False,
        "tier3_entry_date": None,
    }
    try:
        if os.path.exists(COOLDOWN_STATE_FILE):
            with open(COOLDOWN_STATE_FILE, "r") as f:
                saved = json.load(f)
            default.update(saved)
    except (json.JSONDecodeError, IOError) as e:
        logger.warning(f"读取冷静期状态文件失败: {e}")
    return default


def _save_cooldown_state(state: dict):
    """持久化冷静期状态"""
    try:
        with open(COOLDOWN_STATE_FILE, "w") as f:
            json.dump(state, f, indent=2, default=str)
    except IOError as e:
        logger.error(f"保存冷静期状态失败: {e}")


def _detect_recent_tier1_exit_from_vxn(vxn_records: list[dict]) -> str | None:
    """
    从 VXN 数据中检测最近的第一档退出（路径 B：VXN ≤ 25 连续 3 天）。
    用于 cooldown_state.json 丢失时恢复冷静期状态。
    """
    if len(vxn_records) < 4:
        return None

    streak_newest_idx = None
    consecutive = 0

    for i in range(len(vxn_records) - 1, -1, -1):
        if vxn_records[i]["close"] <= TIER1_EXIT_VXN:
            consecutive += 1
            if streak_newest_idx is None:
                streak_newest_idx = i
            if consecutive >= TIER1_EXIT_VXN_DAYS:
                break
        else:
            if streak_newest_idx is not None:
                break
            consecutive = 0

    if consecutive < TIER1_EXIT_VXN_DAYS or streak_newest_idx is None:
        return None

    exit_date = vxn_records[streak_newest_idx]["date"]

    has_risen = any(
        r["date"] > exit_date and r["close"] > TIER1_EXIT_VXN
        for r in vxn_records
    )

    return exit_date if has_risen else None


# ---------------------------------------------------------------------------
# Tier determination (v5.0)
# ---------------------------------------------------------------------------

def _determine_tier(vxn_records: list[dict], ndx_records: list[dict]) -> dict:
    """
    根据 v5.0 规则判断当前档位。
    
    v5.0 主要变更：
    - 第一档进入门槛：19%（正常）/ 21%（短期再入）
    - 第一档退出 B：VXN ≤ 25 连续 3 天
    - 冷静期 + 再入窗口逻辑强化
    - 第三档新增 Forward PE 条件（>80% 分位数进入，≤75% 退出）
    """
    dd = _calculate_drawdown(ndx_records)
    latest_vxn = vxn_records[-1]["close"]
    latest_date = vxn_records[-1]["date"]

    cooldown_state = _load_cooldown_state()
    forward_pe_data = _get_forward_pe()

    drawdown_abs = dd["drawdown_abs"]

    # 统计 VXN 连续天数
    vxn_below_25_days = _count_consecutive_below(vxn_records, TIER3_ENTRY_VXN)
    vxn_above_27_days = _count_consecutive_above(vxn_records, TIER3_EXIT_VXN)
    vxn_below_25_exit_days = _count_consecutive_below(vxn_records, TIER1_EXIT_VXN)

    # Forward PE 分位数
    pe_percentile = forward_pe_data.get("percentile_10y")
    pe_available = forward_pe_data.get("data_available", False)

    # ── 判断当前是否处于冷静期 ──
    in_cooldown = False
    trading_days_since_exit = 999

    if cooldown_state["last_tier1_exit_date"]:
        exit_date = cooldown_state["last_tier1_exit_date"]
        trading_days_after_exit = [
            r for r in ndx_records if r["date"] > exit_date
        ]
        trading_days_since_exit = len(trading_days_after_exit)
        in_cooldown = trading_days_since_exit < COOLDOWN_DAYS

    # ── 推断当前档位（如果状态文件丢失）──
    current_tier = cooldown_state.get("current_tier")
    if not current_tier:
        if drawdown_abs >= TIER1_ENTRY_DRAWDOWN:
            recent_exit_date = _detect_recent_tier1_exit_from_vxn(vxn_records)
            if recent_exit_date:
                ndx_after_exit = [r for r in ndx_records if r["date"] > recent_exit_date]
                trading_days = len(ndx_after_exit)
                if trading_days < COOLDOWN_DAYS:
                    current_tier = "tier2"
                    cooldown_state["last_tier1_exit_date"] = recent_exit_date
                    cooldown_state["in_cooldown"] = True
                    logger.warning(
                        "cooldown_state.json 丢失，从 VXN 模式推断：%s 退出第一档（VXN≤25 连续%d天），"
                        "至今 %d 个交易日 < %d 天冷静期 → 第二档",
                        recent_exit_date, TIER1_EXIT_VXN_DAYS, trading_days, COOLDOWN_DAYS
                    )
                else:
                    current_tier = "tier1"
                    cooldown_state["last_tier1_exit_date"] = recent_exit_date
                    logger.warning(
                        "cooldown_state.json 丢失，从 VXN 模式推断：%s 退出第一档，"
                        "至今 %d 个交易日 ≥ %d 天冷静期 → 第一档",
                        recent_exit_date, trading_days, COOLDOWN_DAYS
                    )
            else:
                current_tier = "tier1"
                logger.warning("cooldown_state.json 丢失，根据回撤 %.2f%% 推断当前为第一档", drawdown_abs)
        elif _check_tier3_entry(vxn_records, drawdown_abs, pe_percentile, pe_available, forward_pe_data):
            current_tier = "tier3"
            logger.warning("cooldown_state.json 丢失，根据 VXN/回撤/PE 推断当前为第三档")
        else:
            current_tier = "tier2"
            logger.warning("cooldown_state.json 丢失，推断当前为第二档")

    # 重新计算冷静期状态
    if cooldown_state.get("last_tier1_exit_date"):
        exit_date = cooldown_state["last_tier1_exit_date"]
        trading_days_after_exit = [
            r for r in ndx_records if r["date"] > exit_date
        ]
        trading_days_since_exit = len(trading_days_after_exit)
        in_cooldown = trading_days_since_exit < COOLDOWN_DAYS

    # ── 从持久化状态恢复第三档 ──
    persistent_tier3 = cooldown_state.get("in_tier3", False)

    # ═══════════════════════════════════════════
    # 第三档判断（优先级：先判断第三档退出，再判断进入）
    # ═══════════════════════════════════════════
    tier3_active = current_tier == "tier3" or persistent_tier3
    tier = None
    reason = ""

    if tier3_active:
        # 当前在第三档 → 检查退出条件
        exit_reason = None

        # 路径 A: VXN > 27 连续 3 天
        if vxn_above_27_days >= TIER3_EXIT_DAYS:
            exit_reason = f"VXN > 27 连续 {vxn_above_27_days} 天，路径 A 退出第三档"

        # 路径 B: 回撤 > 5%
        elif drawdown_abs > TIER3_EXIT_DRAWDOWN:
            exit_reason = f"回撤 {drawdown_abs}% > {TIER3_EXIT_DRAWDOWN}%，路径 B 退出第三档（价格已回调）"

        # 路径 C: PE 分位数 ≤ 75%
        elif pe_available and pe_percentile is not None and pe_percentile <= TIER3_EXIT_PE_PERCENTILE:
            exit_reason = f"Forward PE 分位数 {pe_percentile}% ≤ {TIER3_EXIT_PE_PERCENTILE}%，路径 C 退出第三档（估值回落）"

        if exit_reason:
            tier = "tier2"
            reason = exit_reason
            cooldown_state["in_tier3"] = False
            cooldown_state["tier3_entry_date"] = None
        else:
            tier = "tier3"
            reason = f"维持第三档（VXN={latest_vxn:.1f}，回撤={drawdown_abs}%，PE分位数={pe_percentile}%）"
    else:
        # 当前不在第三档 → 检查进入条件
        tier3_entry_ok = _check_tier3_entry(
            vxn_records, drawdown_abs, pe_percentile, pe_available, forward_pe_data
        )

        if tier3_entry_ok:
            tier = "tier3"
            reason = (
                f"进入第三档：VXN < 25 连续 {vxn_below_25_days} 天，"
                f"回撤 {drawdown_abs}% ≤ {TIER3_ENTRY_DRAWDOWN}%，"
                f"PE 分位数 {pe_percentile}% > {TIER3_ENTRY_PE_PERCENTILE}%"
            )
            cooldown_state["in_tier3"] = True
            cooldown_state["tier3_entry_date"] = latest_date

    # ═══════════════════════════════════════════
    # 第一档/第二档判断（仅当第三档未生效时）
    # ═══════════════════════════════════════════
    if tier is None:
        if current_tier == "tier1":
            # 当前在第一档 → 检查退出条件
            # 路径 A: 回撤恢复至 5% 以内
            if drawdown_abs <= TIER1_EXIT_DRAWDOWN:
                tier = "tier2"
                reason = f"回撤 {drawdown_abs}% ≤ {TIER1_EXIT_DRAWDOWN}%，路径 A 退出第一档"
                cooldown_state["last_tier1_exit_date"] = latest_date
                cooldown_state["in_cooldown"] = True
                _save_cooldown_state(cooldown_state)

            # 路径 B: VXN ≤ 25 连续 3 天
            elif vxn_below_25_exit_days >= TIER1_EXIT_VXN_DAYS:
                tier = "tier2"
                reason = f"VXN ≤ 25 连续 {vxn_below_25_exit_days} 天，路径 B 退出第一档"
                cooldown_state["last_tier1_exit_date"] = latest_date
                cooldown_state["in_cooldown"] = True
                _save_cooldown_state(cooldown_state)

            else:
                # 检查休眠期间是否错过了退出
                hibernation_exit = _detect_recent_tier1_exit_from_vxn(vxn_records)
                stored_exit = cooldown_state.get("last_tier1_exit_date")

                if hibernation_exit and (not stored_exit or hibernation_exit > stored_exit):
                    ndx_after = [r for r in ndx_records if r["date"] > hibernation_exit]
                    days_since = len(ndx_after)

                    if days_since < COOLDOWN_DAYS:
                        tier = "tier2"
                        reason = (
                            f"检测到休眠期间 VXN 退出（{hibernation_exit}，VXN≤25 连续 {TIER1_EXIT_VXN_DAYS} 天），"
                            f"至今 {days_since}/{COOLDOWN_DAYS} 个交易日，仍在冷静期内"
                        )
                        cooldown_state["last_tier1_exit_date"] = hibernation_exit
                        cooldown_state["in_cooldown"] = True
                    else:
                        tier = "tier1"
                        reason = (
                            f"检测到休眠期间 VXN 退出（{hibernation_exit}），"
                            f"至今 {days_since} 个交易日 ≥ {COOLDOWN_DAYS} 天冷静期，正常再入第一档"
                        )
                        cooldown_state["last_tier1_exit_date"] = hibernation_exit
                    _save_cooldown_state(cooldown_state)
                else:
                    tier = "tier1"
                    reason = (
                        f"维持第一档（退出条件未满足：回撤 {drawdown_abs}% > {TIER1_EXIT_DRAWDOWN}%，"
                        f"VXN≤25 连续 {vxn_below_25_exit_days}/{TIER1_EXIT_VXN_DAYS} 天）"
                    )

        else:
            # 当前不在第一档 → 检查进入条件
            if in_cooldown:
                tier = "tier2"
                reason = f"冷静期中（退出后 {trading_days_since_exit}/{COOLDOWN_DAYS} 天），禁止重新进入第一档"

            elif _is_in_reentry_window(trading_days_since_exit, cooldown_state):
                # 短期再入窗口：门槛提高到 21%
                if drawdown_abs >= REENTRY_DRAWDOWN_HIGHER:
                    tier = "tier1"
                    reason = f"回撤 {drawdown_abs}% ≥ {REENTRY_DRAWDOWN_HIGHER}%（短期再入门槛），进入第一档"
                else:
                    tier = "tier2"
                    reason = (
                        f"短期再入窗口中（退出后 {trading_days_since_exit} 天/{REENTRY_WINDOW_DAYS} 天窗口），"
                        f"回撤 {drawdown_abs}% < {REENTRY_DRAWDOWN_HIGHER}%，维持第二档"
                    )

            else:
                # 正常进入条件：回撤 ≥ 19%
                if drawdown_abs >= TIER1_ENTRY_DRAWDOWN:
                    tier = "tier1"
                    reason = f"回撤 {drawdown_abs}% ≥ {TIER1_ENTRY_DRAWDOWN}%，进入第一档"
                else:
                    tier = "tier2"
                    reason = f"回撤 {drawdown_abs}% < {TIER1_ENTRY_DRAWDOWN}%，维持第二档"

    # ── 重新计算冷静期状态 ──
    if cooldown_state.get("last_tier1_exit_date"):
        exit_d = cooldown_state["last_tier1_exit_date"]
        days_after = [r for r in ndx_records if r["date"] > exit_d]
        trading_days_since_exit = len(days_after)
        in_cooldown = trading_days_since_exit < COOLDOWN_DAYS

    # ── 持久化当前状态 ──
    cooldown_state["current_tier"] = tier
    cooldown_state["in_cooldown"] = in_cooldown
    cooldown_state["last_updated"] = datetime.utcnow().isoformat()
    _save_cooldown_state(cooldown_state)

    # 再入窗口信息
    reentry_within_window = _is_in_reentry_window(trading_days_since_exit, cooldown_state)

    return {
        "tier": tier,
        "tier_label": {
            "tier1": "第一档｜极度恐慌",
            "tier2": "第二档｜正常市场",
            "tier3": "第三档｜高估值低波动",
        }[tier],
        "reason": reason,
        "vxn": {
            "latest": latest_vxn,
            "date": latest_date,
            "consecutive_below_25": vxn_below_25_days,
            "consecutive_below_25_exit": vxn_below_25_exit_days,
            "consecutive_above_27": vxn_above_27_days,
        },
        "drawdown": {**dd, "symbol": NDX_SYMBOL, "source": _cache["ndx"].get("source", "NASDAQ")},
        "forward_pe": {
            "current_pe": forward_pe_data.get("current_forward_pe"),
            "current_pe_date": forward_pe_data.get("current_forward_pe_date"),
            "current_pe_source": forward_pe_data.get("current_forward_pe_source"),
            "percentile_10y": forward_pe_data.get("percentile_10y"),
            "data_available": forward_pe_data.get("data_available", False),
            "error": forward_pe_data.get("error"),
            "history_years": forward_pe_data.get("history_years", 0),
        },
        "cooldown": {
            "in_cooldown": in_cooldown,
            "trading_days_since_exit": trading_days_since_exit,
            "cooldown_required_days": COOLDOWN_DAYS,
            "last_tier1_exit_date": cooldown_state["last_tier1_exit_date"],
        },
        "reentry": {
            "within_window": reentry_within_window,
            "window_days": REENTRY_WINDOW_DAYS,
            "normal_threshold": TIER1_ENTRY_DRAWDOWN,
            "elevated_threshold": REENTRY_DRAWDOWN_HIGHER if reentry_within_window else None,
        },
        "rules_version": "5.0.0",
    }


def _check_tier3_entry(
    vxn_records: list[dict],
    drawdown_abs: float,
    pe_percentile: float | None,
    pe_available: bool,
    forward_pe_data: dict,
) -> bool:
    """
    检查第三档进入条件（三个条件必须同时满足）。
    
    条件 A: VXN < 25 连续 3 天
    条件 B: 回撤 ≤ 3%
    条件 C: Forward PE 分位数 > 80%
    """
    # 条件 A: VXN < 25 连续 3 天
    vxn_below_25 = _count_consecutive_below(vxn_records, TIER3_ENTRY_VXN)
    if vxn_below_25 < TIER3_ENTRY_DAYS:
        return False

    # 条件 B: 回撤 ≤ 3%
    if drawdown_abs > TIER3_ENTRY_DRAWDOWN:
        return False

    # 条件 C: PE 分位数 > 80%
    # 安全规则：PE 数据不可用时，条件 C 视为不满足
    if not pe_available or pe_percentile is None:
        return False

    if pe_percentile <= TIER3_ENTRY_PE_PERCENTILE:
        return False

    return True


def _is_in_reentry_window(trading_days_since_exit: int, cooldown_state: dict) -> bool:
    """
    判断是否处于短期再入窗口。
    
    短期再入窗口 = 冷静期结束后（≥ 5 天）到 冷静期结束后 20 天内。
    即：5 ≤ trading_days_since_exit < 5 + 20
    """
    if not cooldown_state.get("last_tier1_exit_date"):
        return False
    return COOLDOWN_DAYS <= trading_days_since_exit < (COOLDOWN_DAYS + REENTRY_WINDOW_DAYS)


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    return {
        "status": "ok",
        "service": "NasdaqDCA VXN + Tier Proxy",
        "version": "5.0.0",
        "timestamp": datetime.utcnow().isoformat(),
    }


@app.get("/vxn/current")
async def vxn_current():
    """获取最新 VXN 收盘值"""
    records = _get_vxn()
    latest = records[-1]
    return {
        "symbol": VXN_SYMBOL,
        "date": latest["date"],
        "close": latest["close"],
        "open": latest.get("open"),
        "high": latest.get("high"),
        "low": latest.get("low"),
        "source": "CBOE",
        "cached_at": _cache["vxn"]["ts"].isoformat() if _cache["vxn"]["ts"] else None,
    }


@app.get("/vxn/history")
async def vxn_history(days: int = Query(default=365, ge=1, le=1825)):
    """获取 VXN 历史收盘数据"""
    records = _get_vxn()
    cutoff = (datetime.utcnow() - timedelta(days=days)).date()
    records = [r for r in records if r["date"] >= cutoff.isoformat()]
    return {
        "symbol": VXN_SYMBOL,
        "count": len(records),
        "records": records,
        "source": "CBOE",
    }


@app.get("/vxn/range")
async def vxn_range(
    from_date: str = Query(..., description="开始日期 YYYY-MM-DD"),
    to_date: str = Query(..., description="结束日期 YYYY-MM-DD"),
):
    """获取指定日期范围的 VXN 数据"""
    try:
        datetime.strptime(from_date, "%Y-%m-%d")
        datetime.strptime(to_date, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(status_code=400, detail="日期格式错误，请使用 YYYY-MM-DD")
    if from_date > to_date:
        raise HTTPException(status_code=400, detail="from_date 不能晚于 to_date")

    records = _get_vxn()
    records = [r for r in records if from_date <= r["date"] <= to_date]
    return {
        "symbol": VXN_SYMBOL,
        "from": from_date,
        "to": to_date,
        "count": len(records),
        "records": records,
        "source": "CBOE",
    }


@app.get("/vxn/drawdown")
async def vxn_drawdown():
    """获取 NDX 当前回撤数据。"""
    ndx = _get_ndx()
    dd = _calculate_drawdown(ndx)
    return {
        "symbol": NDX_SYMBOL,
        **dd,
        "source": _cache["ndx"].get("source", "NASDAQ"),
        "cached_at": _cache["ndx"]["ts"].isoformat() if _cache["ndx"]["ts"] else None,
    }


@app.get("/vxn/forward-pe")
async def vxn_forward_pe():
    """获取最新 Nasdaq-100 Forward PE 及 10 年历史估值分位数。"""
    data = _get_forward_pe()
    return {
        "symbol": NDX_SYMBOL,
        **data,
        "cached_at": _cache["forward_pe"]["ts"].isoformat() if _cache["forward_pe"]["ts"] else None,
    }


@app.get("/vxn/tier")
async def vxn_tier():
    """获取当前定投档位判断结果（v5.0 规则）。"""
    vxn = _get_vxn()
    ndx = _get_ndx()
    result = _determine_tier(vxn, ndx)
    result["timestamp"] = datetime.utcnow().isoformat()
    return result


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8900, log_level="info")
