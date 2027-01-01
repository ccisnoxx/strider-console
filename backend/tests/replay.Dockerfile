ARG REDIS_IMAGE=redis:7.4.5-bookworm
ARG PYTHON_IMAGE=python:3.12.11-slim-bookworm
FROM ${REDIS_IMAGE} AS redis
FROM ${PYTHON_IMAGE} AS dependencies
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
COPY backend/requirements.txt /tmp/
COPY *.whl /tmp/
# 同一专用引擎的两个版本只共用下载缓存，各自在干净的 Python 镜像内解析并检查依赖。
RUN --mount=type=cache,target=/root/.cache/pip \
    python -m pip install --disable-pip-version-check -r /tmp/requirements.txt /tmp/*.whl pytest==9.2.0 \
    && python -m pip check

FROM dependencies
COPY --from=redis /usr/local/bin/redis-server /usr/local/bin/
COPY backend/ backend/
COPY release-manifest.json ./
COPY backend/tests/g1_worker.py backend/tests/g2_worker.py backend/tests/c10_worker.py ./
COPY backend/tests/c03_worker.py c03/workers.py
ENV PYTHONPATH=/app/backend/src:/app/backend:/app:/app/backend/tests
ARG BASE_COMMIT
# slim 镜像清除了标准库字节码。仅构建阶段缓存驱动实际导入的模块，运行时仍禁止写入。
RUN mkdir -p examples frontend && python -m compileall -q backend/src backend/migrations \
    && env -u PYTHONDONTWRITEBYTECODE python backend/tests/replay_build.py "$BASE_COMMIT"
