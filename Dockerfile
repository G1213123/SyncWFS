FROM node:22-bookworm-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TMP_DIR=/tmp \
    APP_DIR=/app \
    BUILD_MVT_MEM=768 \
    GCS_GZIP_TILES=1 \
    GCS_RETAIN_BUILDS=2 \
    GCS_UPLOAD_WORKERS=32 \
    PIPELINE_PREFETCH=1

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

COPY requirements.txt ./
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates python3 python3-pip \
    && pip3 install --no-cache-dir --break-system-packages -r requirements.txt \
    && apt-get purge -y --auto-remove python3-pip \
    && rm -rf /var/lib/apt/lists/* /root/.cache

COPY . .

CMD ["python3", "run_pipeline.py"]