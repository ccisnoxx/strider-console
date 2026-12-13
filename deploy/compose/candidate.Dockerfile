FROM strider-console-c1:7bd66bc
COPY *.whl /tmp/
RUN python -m pip install --disable-pip-version-check --no-index --no-deps --force-reinstall /tmp/*.whl && python -m pip check
