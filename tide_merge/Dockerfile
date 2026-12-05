FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TIDE_DATA_DIR=/data

WORKDIR /app

# 先装依赖,利用构建缓存
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY samples ./samples

# 合档结果写入挂载卷,容器重建后仍可下载上次的完整文件
RUN mkdir -p /data && useradd -r -u 1000 appuser && chown -R appuser:appuser /data /app
USER appuser

EXPOSE 8080

# waitress 生产级 WSGI,分块请求/响应均不在内存中整档缓存
# 合档在应用内串行(全局锁),4 线程足够承载上传/下载
CMD ["waitress-serve", "--host=0.0.0.0", "--port=8080", "--connection-limit=20", "--channel-timeout=300", "--threads=4", "app.web:app"]
