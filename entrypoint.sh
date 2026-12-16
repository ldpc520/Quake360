#!/bin/sh
# 以 root 启动仅为修正 data 卷权限（宿主机目录属主各异），随后降权到 appuser 运行，
# 用户部署时无需手动 chown。
set -e
mkdir -p /app/data
chown -R appuser:appuser /app/data 2>/dev/null || true
exec su -s /bin/sh appuser -c 'exec python app.py'
