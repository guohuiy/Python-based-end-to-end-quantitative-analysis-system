FROM python:3.11-slim AS base

# 系统依赖
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc g++ libpq-dev curl wget git \
    default-jdk-headless \
    && rm -rf /var/lib/apt/lists/*

# Java 环境（PySpark 依赖）
ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /app

# ── 依赖安装层（利用缓存）─────────────────────────────────────
FROM base AS dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r requirements.txt

# ── 应用层 ────────────────────────────────────────────────────
FROM dependencies AS app
COPY . .

# 创建必要目录
RUN mkdir -p data/ods data/dwd models reports logs \
    && chmod -R 755 /app

# 非 root 用户运行
RUN useradd -m -u 1000 astock \
    && chown -R astock:astock /app
USER astock

ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# 健康检查
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD python -c "import src; print('OK')" || exit 1

ENTRYPOINT ["python", "src/main.py"]
CMD ["--mode", "full", "--date", "today"]