#!/bin/bash
# NasdaqDCA VXN 数据代理后端 一键启动脚本
# 用法：在终端里运行  bash start.sh

cd "$(dirname "$0")"

# 如果虚拟环境不存在，自动创建并安装依赖
if [ ! -d ".venv" ]; then
    echo "首次运行，正在创建虚拟环境并安装依赖（约 1-2 分钟）..."
    /opt/homebrew/bin/python3 -m venv .venv
    .venv/bin/pip install --quiet yfinance fastapi uvicorn
fi

# 设置代理（Yahoo Finance 需要走本地代理才能访问）
# 如果你的代理端口不是 7897，请修改下面两行
export https_proxy=http://127.0.0.1:7897
export http_proxy=http://127.0.0.1:7897

echo "正在启动 VXN 数据代理后端..."
echo "地址：http://localhost:8900"
echo "已启用本地代理 127.0.0.1:7897 访问 Yahoo Finance"
echo "看到 'Uvicorn running' 即启动成功，按 Ctrl+C 可停止"
echo "----------------------------------------"
.venv/bin/python main.py
