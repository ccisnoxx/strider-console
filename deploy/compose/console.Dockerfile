# syntax=docker/dockerfile:1
# 生产多阶段镜像：构建上下文为仓库根目录。
# 构建前请先执行 ./scripts/prepare-delivery，将已校验的 Strider wheel 输出到 .delivery/。

FROM node:22-slim AS frontend-builder
WORKDIR /ui
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY frontend/ ./
RUN npm run build

FROM python:3.12.11-slim-bookworm AS runtime
ARG STRIDER_WHEEL=.delivery/strider-1.0.0a2+st402.1-py3-none-any.whl
ARG INSTALL_PARQUET=0

WORKDIR /console
ENV PYTHONPATH=/console/src \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    CONSOLE_UI_ROOT=/console/ui

COPY backend/requirements.txt ./requirements.txt
COPY release-manifest.json ./release-manifest.json
COPY backend/src ./src
COPY backend/migrations ./migrations
COPY backend/alembic.ini ./alembic.ini
COPY scripts/verify-delivery ./scripts/verify-delivery
COPY ${STRIDER_WHEEL} /tmp/wheels/

RUN set -eu \
    && wheel="$(find /tmp/wheels -maxdepth 1 -name '*.whl' | head -n 1)" \
    && [ -n "$wheel" ] \
    && python scripts/verify-delivery --manifest /console/release-manifest.json --wheel "$wheel" --verify-file-sha256 \
    && python -m pip install --disable-pip-version-check --no-cache-dir -r requirements.txt "$wheel" \
    && if [ "$INSTALL_PARQUET" = "1" ]; then python -m pip install --disable-pip-version-check --no-cache-dir "pyarrow>=18,<20"; fi \
    && python -m pip check \
    && python scripts/verify-delivery --manifest /console/release-manifest.json --installed --require-exact-version \
    && rm -rf /tmp/wheels

COPY --from=frontend-builder /ui/dist /console/ui

RUN groupadd --system console \
    && useradd --system --gid console --home /console --shell /usr/sbin/nologin console \
    && mkdir -p /var/lib/strider-console/logs /var/lib/strider-console/publications /var/lib/strider-console/artifacts \
    && chown -R console:console /console /var/lib/strider-console

USER console
EXPOSE 8000

CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "2", "--threads", "4", "--timeout", "60", "--access-logfile", "-", "strider_console.api:create_app()"]
