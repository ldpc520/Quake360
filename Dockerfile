# 基于 Python 3.12 轻量镜像（与宝塔 panel 环境版本一致）
FROM python:3.12-slim

WORKDIR /app

# 中国时区：容器默认 UTC 会让日志/面板时间/定时任务差 8 小时
ENV TZ=Asia/Shanghai

# 基础系统库；aiohttp/apscheduler 均有预编译 wheel，无需 gcc
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tzdata \
    && ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone \
    && rm -rf /var/lib/apt/lists/*

# 先装依赖，利用 Docker 层缓存（requirements 已锁定版本）
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 复制源码（.dockerignore 已排除 config.ini/.secret_key/data 等敏感与运行时文件）
COPY . .

# 应用以非 root 用户运行；入口脚本先以 root 修正 data 卷权限再降权，
# 宿主机目录属主是什么都不用管，部署零手动命令。
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin appuser \
    && mkdir -p /app/data \
    && chown -R appuser:appuser /app/data \
    && chmod +x /app/entrypoint.sh
ENTRYPOINT ["/app/entrypoint.sh"]

# 暴露端口（app.py 已绑定 0.0.0.0:6605）
EXPOSE 6605

