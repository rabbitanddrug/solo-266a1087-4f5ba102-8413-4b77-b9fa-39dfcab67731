FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DATA_DIR=/data

WORKDIR /app

# Compose 的构建上下文是 mirror-demo/，依赖清单位于 app/。
COPY app/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# 将 app/ 内容放到 /app，保证 python app.py 能找到同目录 storage.py 和 templates/。
COPY app/ ./

RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 5000

CMD ["python", "app.py"]
