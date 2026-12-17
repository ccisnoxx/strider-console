# syntax=docker/dockerfile:1
# 远程 Docker 执行节点专用镜像：构建上下文为仓库根目录。
# 与 Web/Dispatcher 镜像严格分离：仅节点镜像包含固定版本 Docker CLI，不打包前端静态产物。
# 构建前请先执行 ./scripts/prepare-delivery，将已校验的 Strider wheel 输出到 .delivery/。

FROM docker:27.5.1-cli AS docker-cli

FROM python:3.12.11-slim-bookworm AS runtime
ARG STRIDER_WHEEL=.delivery/strider-1.0.0a2+st402.1-py3-none-any.whl
ARG INSTALL_PARQUET=0

WORKDIR /console
ENV PYTHONPATH=/console/src \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker

COPY backend/requirements.txt ./requirements.txt
COPY release-manifest.json ./release-manifest.json
COPY backend/src ./src
COPY scripts/verify-delivery ./scripts/verify-delivery
COPY ${STRIDER_WHEEL} /tmp/wheels/

RUN set -eu \
    && command -v docker >/dev/null 2>&1 \
    && docker --version \
    && wheel="$(find /tmp/wheels -maxdepth 1 -name '*.whl' | head -n 1)" \
    && [ -n "$wheel" ] \
    && python scripts/verify-delivery --manifest /console/release-manifest.json --wheel "$wheel" --verify-file-sha256 \
    && python -m pip install --disable-pip-version-check --no-cache-dir -r requirements.txt "$wheel" \
    && if [ "$INSTALL_PARQUET" = "1" ]; then python -m pip install --disable-pip-version-check --no-cache-dir "pyarrow>=18,<20"; fi \
    && python -m pip check \
    && python scripts/verify-delivery --manifest /console/release-manifest.json --installed --require-exact-version \
    && rm -rf /tmp/wheels

RUN groupadd --system console \
    && useradd --system --gid console --home /console --shell /usr/sbin/nologin console \
    && mkdir -p /etc/strider-node /var/lib/strider-console/logs /var/lib/strider-console/publications /var/lib/strider-console/artifacts \
    && chown -R console:console /console /var/lib/strider-console

USER console
EXPOSE 9100

CMD ["python", "-m", "strider_console.node_agent", "--config", "/etc/strider-node/node-agent.json"]
