# 过磅采集排障演练镜像：采集器(FastAPI 排障页 + 归档) 与 模拟地磅共用同一镜像，
# 靠 docker-compose 里的 command 区分角色。
FROM python:3.12-slim-bookworm

# strace 用于在卡单窗口对采集器进程做实测系统调用记录
RUN apt-get update \
    && apt-get install -y --no-install-recommends strace ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY collector /app/collector
COPY scale /app/scale
COPY scripts /app/scripts

RUN mkdir -p /data/traces /reports

ENV DATA_DIR=/data \
    REPORT_DIR=/reports \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/collector \
    SCALE_CONTROL_URL=http://scale:8081

EXPOSE 8000

# 默认角色：采集器 + FastAPI 排障页
CMD ["python", "-m", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
