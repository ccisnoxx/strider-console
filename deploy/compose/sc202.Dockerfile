ARG BASE=strider-console-c1:7bd66bc
FROM ${BASE}
COPY backend/src /probe/backend/src
COPY sc202_worker.py /probe/integration/sc202_worker.py
COPY build.json /probe/build.json
COPY registry.json /probe/registry.json
# 不依赖外部挂载的爬虫、注册表或框架代码。
CMD ["python", "-m", "sc202_worker"]
