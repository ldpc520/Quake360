#!/bin/sh
# 以 root 启动仅为修正 data 卷权限（宿主机目录属主各异），随后降权到 appuser 运行，
# 用户部署时无需手动 chown。gunicorn workers=1（保调度器/扫描线程只启动一次）+ 多线程。
set -e
export TZ="${TZ:-Asia/Shanghai}"
mkdir -p /app/data
chown -R appuser:appuser /app/data 2>/dev/null || true
HOST=$(su -s /bin/sh appuser -c 'python -c "from config_manager import get_bind_host; print(get_bind_host())"' 2>/dev/null || echo 0.0.0.0)
case "$HOST" in ''|*[!A-Za-z0-9.:-]*) HOST=0.0.0.0;; esac
exec su -s /bin/sh appuser -c "exec gunicorn --workers 1 --threads 8 --timeout 180 --bind $HOST:6605 app:app"
