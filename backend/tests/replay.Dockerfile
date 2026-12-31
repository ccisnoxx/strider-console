ARG REDIS_IMAGE=redis:7.4.5-bookworm
ARG PYTHON_IMAGE=python:3.12.11-slim-bookworm
FROM ${REDIS_IMAGE} AS redis
FROM ${PYTHON_IMAGE}
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
COPY backend/requirements.txt /tmp/
COPY *.whl /tmp/
RUN python -m pip install --disable-pip-version-check --no-cache-dir -r /tmp/requirements.txt /tmp/*.whl pytest==9.2.0 && python -m pip check
COPY --from=redis /usr/local/bin/redis-server /usr/local/bin/
COPY backend/ backend/
COPY release-manifest.json ./
COPY backend/tests/g1_worker.py backend/tests/g2_worker.py backend/tests/c10_worker.py ./
COPY backend/tests/c03_worker.py c03/workers.py
ENV PYTHONPATH=/app/backend/src:/app/backend:/app:/app/backend/tests
ARG BASE_COMMIT
RUN mkdir -p examples frontend && python -m compileall -q backend/src && python backend/tests/replay_build.py "$BASE_COMMIT"
