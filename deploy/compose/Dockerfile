FROM python:3.12.11-slim-bookworm
COPY strider.tar.gz requirements.txt /tmp/
RUN python -m pip install --disable-pip-version-check --no-cache-dir -r /tmp/requirements.txt /tmp/strider.tar.gz && python -m pip check
WORKDIR /probe
ENV PYTHONPATH=/probe/backend/src:/probe/examples/catalog-crawler:/probe/integration PYTHONDONTWRITEBYTECODE=1
