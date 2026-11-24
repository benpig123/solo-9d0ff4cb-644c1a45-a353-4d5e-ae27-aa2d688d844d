FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    NATLAB_COOLDOWN_SECONDS=60 \
    NATLAB_DB_PATH=/data/natlab.sqlite3

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY natlab ./natlab
COPY wsgi.py ./

RUN useradd --create-home --uid 10001 natlab \
    && mkdir -p /data \
    && chown -R natlab:natlab /app /data
USER natlab

EXPOSE 8000

# 两个 gunicorn worker 进程共享同一个 SQLite 状态库（NATLAB_DB_PATH），
# 跨进程一致性由 natlab/db.py 的 BEGIN IMMEDIATE 写事务 + WAL 只读快照保证：
# 抢最后一个公网端口只有一笔能提交，关闭连接与登记冷却同事务生效，查询不等待
# 写锁。--threads 仍用于单 worker 内的 HTTP 并发。
CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "2", "--threads", "8", "--timeout", "120", "--access-logfile", "-", "wsgi:app"]
