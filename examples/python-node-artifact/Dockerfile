FROM node:22-bookworm-slim AS node-runtime

FROM python:3.12.11-slim-bookworm

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    STRIDER_PROJECT_ROOT=/app \
    PYTHONPATH=/app

COPY --from=node-runtime /usr/local/bin/node /usr/local/bin/node
COPY package.json package-lock.json ./
COPY manifest.yaml ./manifest.yaml
COPY node ./node
COPY scripts ./scripts
COPY _strider_script_entries.py ./_strider_script_entries.py
COPY baked.json /etc/strider-worker/baked.json
