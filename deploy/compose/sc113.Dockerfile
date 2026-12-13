FROM python:3.12.11-slim-bookworm AS platform
WORKDIR /console
COPY requirements.txt .
RUN python -m pip install --disable-pip-version-check --no-cache-dir -r requirements.txt && python -m pip check

# 只复用本机 C1 的锁定依赖。安装本轮固定候选 wheel，不在旧镜像中原地运行派发器。
FROM strider-console-c1:7bd66bc
COPY --from=platform /usr/local/lib/python3.12/site-packages/ /usr/local/lib/python3.12/site-packages/
COPY *.whl /tmp/
RUN python -m pip install --disable-pip-version-check --no-index --no-deps --force-reinstall /tmp/*.whl && python -m pip check
COPY catalog-crawler /probe/examples/catalog-crawler
COPY catalog-crawler/strider.yaml /probe/strider.yaml
