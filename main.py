"""
Nasdaq-100 DCA Discipline - VXN + NDX Data Proxy Backend
=========================================================
数据源：
  VXN: CBOE 官方  https://cdn.cboe.com/api/global/us_indices/daily_prices/VXN_History.csv
  NDX: NASDAQ 官方 API（优先） / FRED NASDAQ100（降级） (用于计算回撤)

规则版本：v4.2 (2026-11-21)

Endpoints:
  GET /health              — 健康检查
  GET /vxn/current         — 最新 VXN 收盘值
  GET /vxn/history?days=N  — 历史 VXN 收盘数据
  GET /vxn/range?from=YYYY-MM-DD&to=YYYY-MM-DD
  GET /vxn/drawdown        — 当前回撤数据（52周滚动最高点）
  GET /vxn/tier            — 当前档位判断 + 判断依据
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
    description="VXN data + NDX drawdown + tier determination for Nasdaq-100 DCA discipline",
    version="4.2.0",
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

USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

# 缓存 TTL
CACHE_TTL = 600  # 10 分钟

# 冷静期状态文件路径
COOLDOWN_STATE_FILE = os.path.join(os.path.dirname(__file__), "cooldown_state.json")

# ---------------------------------------------------------------------------
# Tier v4.0 规则常量
# ---------------------------------------------------------------------------
# 第一档进入
TIER1_ENTRY_DRAWDOWN = 10.0         # 回撤 ≥ 10%
# 第一档退出
TIER1_EXIT_DRAWDOWN = 5.0           # 路径 A: 回撤 ≤ 5%
TIER1_EXIT_VXN = 30.0               # 路径 B: VXN ≤ 30
TIER1_EXIT_VXN_DAYS = 3             # 路径 B: 连续 3 天
# 冷静期
COOLDOWN_DAYS = 5                   # 退出后 5 个交易日
# 短期再入
REENTRY_WINDOW_DAYS = 20            # 20 个交易日内
REENTRY_DRAWDOWN_HIGHER = 12.0      # 门槛提高到 12%
# 第三档
TIER3_ENTRY_VXN = 25.0              # VXN < 25 连续 3 天
TIER3_ENTRY_DAYS = 3
TIER3_ENTRY_DRAWDOWN = 3.0          # 回撤 ≤ 3% 才触发（高位+低波动才防御）
TIER3_EXIT_VXN = 27.0               # VXN > 27 连续 3 天
TIER3_EXIT_DAYS = 3
TIER3_EXIT_DRAWDOWN = 5.0           # 回撤 > 5% 退出（价格已回调，恢复定投）

# ---------------------------------------------------------------------------
# Cache
# ---------------------------------------------------------------------------
_cache: dict = {
    "vxn": {"data": None, "ts": None},
    "ndx": {"data": None, "ts": None, "source": None},
}


def _is_stale(cache_key: str) -> bool:
    entry = _cache[cache_key]
    if entry["data"] is None or entry["ts"] is None:
        return True
    return (datetime.utcnow() - entry["ts"]).total_seconds() > CACHE_TTL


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
NASDAQ_NDX_INFO_URL = "https://api.nasdaq.com/api/quote/NDX/info"  # 实时价格（无 T+1 延迟）
FRED_NDX_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=NASDAQ100"


def _parse_nasdaq_price(raw: str) -> float:
    """解析 NASDAQ API 价格字符串，如 '$25,028.98' → 25028.98"""
    return float(raw.replace("$", "").replace(",", ""))


def _fetch_ndx_realtime() -> dict | None:
    """
    从 NASDAQ info API 获取最新价格（可能是当日盘中价或前一交易日收盘价）。
    返回 {"date": "YYYY-MM-DD", "close": float}，失败返回 None。
    此端点无 T+1 延迟，用于弥补 historical API 的滞后。
    """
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

        # 日期格式: "Dec 1, 2026"
        dt = datetime.strptime(date_str, "%b %d, %Y")
        return {"date": dt.strftime("%Y-%m-%d"), "close": round(price, 2)}

    except Exception as e:
        logger.warning(f"NASDAQ 实时价格获取失败（降级到历史数据）: {e}")
        return None


def _fetch_ndx_nasdaq() -> list[dict]:
    """
    从 NASDAQ 官方 API 拉取 NDX 最近 2 年日线数据。
    返回记录列表（日期升序），每项含 date / close / open / high / low。
    """
    today = date.today()
    two_years_ago = today - timedelta(days=730)

    params = {
        "assetclass": "index",
        "fromdate": two_years_ago.strftime("%Y-%m-%d"),
        "limit": 520,  # ~2 年交易日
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
            # NASDAQ API 日期格式: "MM/DD/YYYY"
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

    # 按日期升序排列（NASDAQ API 返回降序）
    records.sort(key=lambda r: r["date"])

    # 合并实时价格（info API 无 T+1 延迟，可弥补 historical API 的滞后）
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
                logger.info(
                    f"NDX 实时价格已合并: {realtime['date']} = {realtime['close']}"
                    f"（历史最新: {latest_hist_date}）"
                )
    except Exception as e:
        logger.warning(f"NDX 实时价格合并失败: {e}")

    logger.info(f"NDX 数据获取成功(NASDAQ): {len(records)} 条记录 ({records[0]['date']} ~ {records[-1]['date']})")
    return records


def _fetch_ndx_fred() -> list[dict]:
    """
    从 FRED (圣路易斯联储) 拉取 NASDAQ100 历史数据作为降级方案。
    FRED 是政府机构数据源，无反爬、数据中心 IP 稳定可访问。
    CSV 格式: observation_date,NASDAQ100
    注意：FRED 数据通常滞后 1 个交易日。
    """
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
    """
    获取 NDX 日线数据：优先 NASDAQ 官方（最新），失败自动降级 FRED（稳定）。
    返回记录列表（日期升序）。
    """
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
# Drawdown calculation
# ---------------------------------------------------------------------------

def _calculate_drawdown(ndx_records: list[dict]) -> dict:
    """
    计算滚动 52 周（365 天）回撤。
    返回:
      - current_price: 最新收盘价
      - high_52w: 52 周最高收盘价
      - high_52w_date: 最高点日期
      - drawdown_pct: 回撤百分比（正数表示下跌）
    """
    today = date.today()
    cutoff = today - timedelta(days=365)

    # 筛选 52 周内的数据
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
        "drawdown_pct": round(drawdown, 2),  # 负数 = 下跌
        "drawdown_abs": round(abs(drawdown), 2),  # 正数绝对值
    }


# ---------------------------------------------------------------------------
# Consecutive days helper
# ---------------------------------------------------------------------------

def _consecutive_above(records: list[dict], threshold: float, days: int) -> bool:
    """检查最近 N 天是否连续高于阈值"""
    if len(records) < days:
        return False
    recent = records[-days:]
    return all(r["close"] > threshold for r in recent)


def _consecutive_below(records: list[dict], threshold: float, days: int) -> bool:
    """检查最近 N 天是否连续低于阈值"""
    if len(records) < days:
        return False
    recent = records[-days:]
    return all(r["close"] < threshold for r in recent)


def _count_consecutive_below(records: list[dict], threshold: float) -> int:
    """从最新一天往回数，连续低于阈值的交易天数"""
    count = 0
    for r in reversed(records):
        if r["close"] <= threshold:
            count += 1
        else:
            break
    return count


# ---------------------------------------------------------------------------
# Cooldown state persistence
# ---------------------------------------------------------------------------

def _load_cooldown_state() -> dict:
    """加载冷静期状态"""
    default = {
        "in_cooldown": False,
        "cooldown_start_date": None,    # 冷静期开始的日期
        "cooldown_start_trading_day": 0, # 冷静期开始时的交易天数计数
        "last_tier1_exit_date": None,    # 上次退出第一档的日期
        "last_tier1_exit_trading_day": 0,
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
    从 VXN 数据中检测最近的第一档退出（路径 B：VXN ≤ 30 连续 3 天）。
    
    当 cooldown_state.json 丢失时，用此函数从历史 VXN 数据推断：
    是否在最近发生过"VXN ≤ 30 连续 3 天"的退出事件。
    
    算法：从最新记录往回扫描，找到 VXN ≤ 30 的最长连续段。
    退出日期 = 该连续段中最新的一天（即退出确认日）。
    必须满足：退出日之后有 VXN > 30 的记录（确认退出后恐慌回升）。
    
    Returns:
        退出日期（YYYY-MM-DD）如果检测到，否则 None
    """
    if len(vxn_records) < 4:
        return None
    
    # 从最新往前找连续 ≤ 30 的天数，同时记录该段中最新一天的索引
    streak_newest_idx = None
    consecutive = 0
    
    for i in range(len(vxn_records) - 1, -1, -1):
        if vxn_records[i]["close"] <= TIER1_EXIT_VXN:
            consecutive += 1
            if streak_newest_idx is None:
                streak_newest_idx = i  # 连续段中最新的一天
            if consecutive >= TIER1_EXIT_VXN_DAYS:
                break
        else:
            if streak_newest_idx is not None:
                # 之前已找到一段连续 ≤30，现在遇到 >30 → 确认退出后回升
                break
            consecutive = 0
    
    if consecutive < TIER1_EXIT_VXN_DAYS or streak_newest_idx is None:
        return None
    
    exit_date = vxn_records[streak_newest_idx]["date"]
    
    # 验证：退出日之后必须有 VXN > 30（否则可能还在 ≤30 区间内，不算退出）
    has_risen = any(
        r["date"] > exit_date and r["close"] > TIER1_EXIT_VXN
        for r in vxn_records
    )
    
    return exit_date if has_risen else None


# ---------------------------------------------------------------------------
# Tier determination (v4.0)
# ---------------------------------------------------------------------------

def _determine_tier(vxn_records: list[dict], ndx_records: list[dict]) -> dict:
    """
    根据 v4.0 规则判断当前档位。
    返回完整判断结果，包含所有依据。
    """
    dd = _calculate_drawdown(ndx_records)
    latest_vxn = vxn_records[-1]["close"]
    latest_date = vxn_records[-1]["date"]

    cooldown_state = _load_cooldown_state()

    drawdown_abs = dd["drawdown_abs"]

    # 统计 VXN 连续低于各阈值的天数
    vxn_below_30_days = _count_consecutive_below(vxn_records, TIER1_EXIT_VXN)
    vxn_below_25_days = _count_consecutive_below(vxn_records, TIER3_ENTRY_VXN)
    vxn_above_27_days = 0
    # 从最新往回数连续 > 27 的天数
    for r in reversed(vxn_records):
        if r["close"] > TIER3_EXIT_VXN:
            vxn_above_27_days += 1
        else:
            break

    # ── 判断当前是否处于冷静期 ──
    in_cooldown = False
    trading_days_since_exit = 999  # 默认很大

    if cooldown_state["last_tier1_exit_date"]:
        # 计算从退出日到最新日之间有多少个交易日的 NDX 数据
        exit_date = cooldown_state["last_tier1_exit_date"]
        trading_days_after_exit = [
            r for r in ndx_records if r["date"] > exit_date
        ]
        trading_days_since_exit = len(trading_days_after_exit)

        if trading_days_since_exit < COOLDOWN_DAYS:
            in_cooldown = True
        else:
            in_cooldown = False

    # ── 确定当前档位 ──
    # 优先从持久化状态读取；若文件丢失（如 Render 重新部署），从数据推断
    current_tier = cooldown_state.get("current_tier")
    if not current_tier:
        # 状态文件丢失，根据当前数据 + VXN 退出模式推断档位
        if drawdown_abs >= TIER1_ENTRY_DRAWDOWN:
            # 回撤 ≥ 10%，大概率是第一档。但需要检查是否最近退出过
            recent_exit_date = _detect_recent_tier1_exit_from_vxn(vxn_records)
            if recent_exit_date:
                # 从 NDX 数据计算退出后经过了多少个交易日
                ndx_after_exit = [r for r in ndx_records if r["date"] > recent_exit_date]
                trading_days = len(ndx_after_exit)
                if trading_days < COOLDOWN_DAYS:
                    # 还在冷静期内 → 第二档
                    current_tier = "tier2"
                    cooldown_state["last_tier1_exit_date"] = recent_exit_date
                    cooldown_state["in_cooldown"] = True
                    logger.warning(
                        "cooldown_state.json 丢失，从 VXN 模式推断：%s 退出第一档（VXN≤30 连续%d天），"
                        "至今 %d 个交易日 < %d 天冷静期 → 第二档（冷静期）",
                        recent_exit_date, TIER1_EXIT_VXN_DAYS, trading_days, COOLDOWN_DAYS
                    )
                else:
                    # 冷静期已过，正常回到第一档
                    current_tier = "tier1"
                    cooldown_state["last_tier1_exit_date"] = recent_exit_date
                    logger.warning(
                        "cooldown_state.json 丢失，从 VXN 模式推断：%s 退出第一档，"
                        "至今 %d 个交易日 ≥ %d 天冷静期 → 第一档（再入）",
                        recent_exit_date, trading_days, COOLDOWN_DAYS
                    )
            else:
                current_tier = "tier1"
                logger.warning("cooldown_state.json 丢失，根据回撤 %.2f%% 推断当前为第一档", drawdown_abs)
        elif vxn_below_25_days >= TIER3_ENTRY_DAYS and drawdown_abs <= TIER3_ENTRY_DRAWDOWN:
            current_tier = "tier3"
            logger.warning("cooldown_state.json 丢失，根据 VXN/回撤 推断当前为第三档")
        else:
            current_tier = "tier2"
            logger.warning("cooldown_state.json 丢失，推断当前为第二档")

    # ── 推断完成后，重新计算冷静期状态 ──
    # （如果推断过程中设置了 last_tier1_exit_date，需要基于它重新算 in_cooldown）
    if cooldown_state.get("last_tier1_exit_date"):
        exit_date = cooldown_state["last_tier1_exit_date"]
        trading_days_after_exit = [
            r for r in ndx_records if r["date"] > exit_date
        ]
        trading_days_since_exit = len(trading_days_after_exit)
        in_cooldown = trading_days_since_exit < COOLDOWN_DAYS

    # ── 第三档判断（不受冷静期影响） ──
    if vxn_below_25_days >= TIER3_ENTRY_DAYS and drawdown_abs <= TIER3_ENTRY_DRAWDOWN:
        # 检查是否应该从第三档退出
        if current_tier == "tier3":
            if vxn_above_27_days >= TIER3_EXIT_DAYS:
                tier = "tier2"
                reason = f"VXN > 27 连续 {vxn_above_27_days} 天，退出第三档"
            elif drawdown_abs > TIER3_EXIT_DRAWDOWN:
                tier = "tier2"
                reason = f"回撤 {drawdown_abs}% > {TIER3_EXIT_DRAWDOWN}%，退出第三档（价格已回调，恢复正常定投）"
            else:
                tier = "tier3"
                reason = f"VXN < 25 连续 {vxn_below_25_days} 天且回撤 {drawdown_abs}% ≤ {TIER3_ENTRY_DRAWDOWN}%，维持第三档"
        else:
            tier = "tier3"
            reason = f"VXN < 25 连续 {vxn_below_25_days} 天且回撤 {drawdown_abs}% ≤ {TIER3_ENTRY_DRAWDOWN}%，进入第三档"
    elif vxn_below_25_days >= TIER3_ENTRY_DAYS and drawdown_abs > TIER3_ENTRY_DRAWDOWN:
        # VXN 低但市场已有回调 → 正常定投，不错过低吸机会
        tier = "tier2"
        reason = f"VXN < 25 连续 {vxn_below_25_days} 天，但回撤 {drawdown_abs}% > {TIER3_ENTRY_DRAWDOWN}%，维持第二档（回调后低波动是买入机会）"
    else:
        # 不在第三档条件 → 看第一档和第二档

        # ── 第一档退出条件检查（如果当前在第一档） ──
        if current_tier == "tier1":
            # 路径 A: 回撤恢复
            if drawdown_abs <= TIER1_EXIT_DRAWDOWN:
                tier = "tier2"
                reason = f"回撤 {drawdown_abs}% ≤ {TIER1_EXIT_DRAWDOWN}%，路径 A 退出第一档"
                # 记录退出时间，触发冷静期
                cooldown_state["last_tier1_exit_date"] = latest_date
                cooldown_state["in_cooldown"] = True
                _save_cooldown_state(cooldown_state)
            # 路径 B: VXN 回落
            elif vxn_below_30_days >= TIER1_EXIT_VXN_DAYS:
                tier = "tier2"
                reason = f"VXN ≤ 30 连续 {vxn_below_30_days} 天，路径 B 退出第一档"
                cooldown_state["last_tier1_exit_date"] = latest_date
                cooldown_state["in_cooldown"] = True
                _save_cooldown_state(cooldown_state)
            else:
                # 当前数据不满足退出条件，但需检查休眠期间是否错过了 VXN 退出
                # （Render 免费实例休眠后，cooldown_state.json 可能丢失或过期）
                hibernation_exit = _detect_recent_tier1_exit_from_vxn(vxn_records)
                stored_exit = cooldown_state.get("last_tier1_exit_date")

                if hibernation_exit and (not stored_exit or hibernation_exit > stored_exit):
                    # 休眠期间发生了 VXN 退出，但未被记录
                    ndx_after = [r for r in ndx_records if r["date"] > hibernation_exit]
                    days_since = len(ndx_after)

                    if days_since < COOLDOWN_DAYS:
                        tier = "tier2"
                        reason = (
                            f"检测到休眠期间 VXN 退出（{hibernation_exit}，VXN≤30 连续 {TIER1_EXIT_VXN_DAYS} 天），"
                            f"至今 {days_since}/{COOLDOWN_DAYS} 个交易日，仍在冷静期内"
                        )
                        cooldown_state["last_tier1_exit_date"] = hibernation_exit
                        cooldown_state["in_cooldown"] = True
                        logger.warning(
                            "休眠退出检测：%s VXN 退出，至今 %d 个交易日 < %d 天冷静期 → 第二档（冷静期）",
                            hibernation_exit, days_since, COOLDOWN_DAYS
                        )
                    else:
                        tier = "tier1"
                        reason = (
                            f"检测到休眠期间 VXN 退出（{hibernation_exit}），"
                            f"至今 {days_since} 个交易日 ≥ {COOLDOWN_DAYS} 天冷静期，正常再入第一档"
                        )
                        cooldown_state["last_tier1_exit_date"] = hibernation_exit
                        logger.warning(
                            "休眠退出检测：%s VXN 退出，至今 %d 个交易日 ≥ %d 天冷静期 → 第一档（正常再入）",
                            hibernation_exit, days_since, COOLDOWN_DAYS
                        )
                    _save_cooldown_state(cooldown_state)
                else:
                    tier = "tier1"
                    reason = f"维持第一档（退出条件未满足：回撤 {drawdown_abs}% > {TIER1_EXIT_DRAWDOWN}%，VXN≤30 连续 {vxn_below_30_days}/{TIER1_EXIT_VXN_DAYS} 天）"

        else:
            # 当前不在第一档 → 检查是否应该进入第一档
            if in_cooldown:
                tier = "tier2"
                reason = f"冷静期中（退出后 {trading_days_since_exit}/{COOLDOWN_DAYS} 天），忽略第一档进入条件"
            elif trading_days_since_exit <= REENTRY_WINDOW_DAYS and cooldown_state["last_tier1_exit_date"]:
                # 短期再入：门槛提高到 12%
                if drawdown_abs >= REENTRY_DRAWDOWN_HIGHER:
                    tier = "tier1"
                    reason = f"回撤 {drawdown_abs}% ≥ {REENTRY_DRAWDOWN_HIGHER}%（短期再入门槛），进入第一档"
                else:
                    tier = "tier2"
                    reason = f"回撤 {drawdown_abs}% < {REENTRY_DRAWDOWN_HIGHER}%（短期再入门槛），维持第二档"
            else:
                # 正常进入条件：回撤 ≥ 10%
                if drawdown_abs >= TIER1_ENTRY_DRAWDOWN:
                    tier = "tier1"
                    reason = f"回撤 {drawdown_abs}% ≥ {TIER1_ENTRY_DRAWDOWN}%，进入第一档"
                else:
                    tier = "tier2"
                    reason = f"回撤 {drawdown_abs}% < {TIER1_ENTRY_DRAWDOWN}%，维持第二档"

    # ── 重新计算冷静期状态（休眠检测 / 推断逻辑可能已更新 last_tier1_exit_date）──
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

    return {
        "tier": tier,
        "tier_label": {
            "tier1": "第一档｜极度恐慌",
            "tier2": "第二档｜正常市场",
            "tier3": "第三档｜低波动",
        }[tier],
        "reason": reason,
        "vxn": {
            "latest": latest_vxn,
            "date": latest_date,
            "consecutive_below_30": vxn_below_30_days,
            "consecutive_below_25": vxn_below_25_days,
            "consecutive_above_27": vxn_above_27_days,
        },
        "drawdown": {**dd, "symbol": NDX_SYMBOL, "source": _cache["ndx"].get("source", "NASDAQ")},
        "cooldown": {
            "in_cooldown": in_cooldown,
            "trading_days_since_exit": trading_days_since_exit,
            "cooldown_required_days": COOLDOWN_DAYS,
            "last_tier1_exit_date": cooldown_state["last_tier1_exit_date"],
        },
        "reentry": {
            "within_window": trading_days_since_exit <= REENTRY_WINDOW_DAYS,
            "window_days": REENTRY_WINDOW_DAYS,
            "normal_threshold": TIER1_ENTRY_DRAWDOWN,
            "elevated_threshold": REENTRY_DRAWDOWN_HIGHER if trading_days_since_exit <= REENTRY_WINDOW_DAYS else None,
        },
        "rules_version": "4.2.0",
    }


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    return {
        "status": "ok",
        "service": "NasdaqDCA VXN + Tier Proxy",
        "version": "4.2.0",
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
    """
    获取 NDX 当前回撤数据。
    返回滚动 52 周最高点、当前价格、回撤百分比。
    """
    ndx = _get_ndx()
    dd = _calculate_drawdown(ndx)
    return {
        "symbol": NDX_SYMBOL,
        **dd,
        "source": _cache["ndx"].get("source", "NASDAQ"),
        "cached_at": _cache["ndx"]["ts"].isoformat() if _cache["ndx"]["ts"] else None,
    }


@app.get("/vxn/tier")
async def vxn_tier():
    """
    获取当前定投档位判断结果。
    返回档位、标签、判断依据、VXN 状态、回撤数据、冷静期状态。
    """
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
