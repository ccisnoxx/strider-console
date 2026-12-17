FROM mcr.microsoft.com/playwright/python:v1.51.0-noble

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    STRIDER_PROJECT_ROOT=/app \
    PYTHONPATH=/app

COPY manifest.yaml ./manifest.yaml
COPY scripts ./scripts
COPY _strider_script_entries.py ./_strider_script_entries.py
COPY baked.json /etc/strider-worker/baked.json
