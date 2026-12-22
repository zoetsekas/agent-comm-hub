FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HUB_DB_PATH=/data/agent_hub.db \
    HUB_FILES_DIR=/data/files \
    HUB_HOST=0.0.0.0 \
    HUB_PORT=8000

WORKDIR /app

# Copy package metadata and source, then install cleanly
COPY pyproject.toml README.md ./
COPY agent_hub ./agent_hub

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir . \
    && groupadd --system hubuser \
    && useradd --system --gid hubuser --home-dir /app --shell /sbin/nologin hubuser \
    && mkdir -p /data /data/files \
    && chown -R hubuser:hubuser /data /app

USER hubuser

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/v1/health', timeout=3)"]

CMD ["uvicorn", "agent_hub.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
