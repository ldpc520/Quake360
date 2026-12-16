# 基于 Python 3.12 轻量镜像（与宝塔 panel 环境版本一致）
FROM python:3.12-slim

WORKDIR /app

# 基础系统库；aiohttp/apscheduler 均有预编译 wheel，无需 gcc
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/*

# 先装依赖，利用 Docker 层缓存（requirements 已锁定版本）
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 复制源码（.dockerignore 已排除 config.ini/.secret_key/data 等敏感与运行时文件）
COPY . .

# 非 root 运行；data 为持久卷（配置/数据库/密钥/令牌/存档都在里面）
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin appuser \
    && mkdir -p /app/data \
    && chown -R appuser:appuser /app/data
USER appuser

# 暴露端口（app.py 已绑定 0.0.0.0:6605）
EXPOSE 6605

# 启动：init_db -> 调度器 -> Flask
CMD ["python", "app.py"]
