#!/usr/bin/env bash
# 在 Linux 云服务器上启动本项目的便捷脚本
set -e

cd "$(dirname "$0")"

# 如未创建虚拟环境则创建并安装依赖
if [ ! -d venv ]; then
  python3 -m venv venv
  ./venv/bin/pip install --upgrade pip
  ./venv/bin/pip install -r requirements.txt
fi

# 启动（0.0.0.0:5000，可被外部访问；如需后台运行加 nohup ... &）
./venv/bin/python app.py
