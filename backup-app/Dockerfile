FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

EXPOSE 8000

# Flask 内置服务（threaded）+ SQLite WAL。并发正确性由只读快照与
# 发布/登记处的 BEGIN IMMEDIATE 版本 CAS 保证，不依赖单 worker。
CMD ["python", "-m", "app.server"]
