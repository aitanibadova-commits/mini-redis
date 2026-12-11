FROM python:3.12-alpine
WORKDIR /app
COPY miniredis ./miniredis
VOLUME /data
EXPOSE 6379
CMD ["python", "-m", "miniredis", "--host", "0.0.0.0", "--port", "6379", "--aof", "/data/appendonly.aof"]
