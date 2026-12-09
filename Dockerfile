FROM python:3.11-slim

WORKDIR /app
COPY app/server.py /app/server.py

ENV DATA_DIR=/data \
    PORT=8000 \
    PYTHONUNBUFFERED=1

EXPOSE 8000
VOLUME ["/data"]

CMD ["python", "-I", "/app/server.py"]
