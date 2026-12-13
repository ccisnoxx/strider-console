ARG BASE=strider-console-c1:7bd66bc
FROM ${BASE}
COPY strider.yaml /probe/strider.yaml
COPY backend /probe/backend
COPY execution.py build.json registry.json /probe/
CMD ["python", "-m", "execution", "supervise"]
