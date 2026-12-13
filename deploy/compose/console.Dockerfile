FROM python:3.12.11-slim-bookworm
WORKDIR /console
COPY requirements.txt .
RUN python -m pip install --disable-pip-version-check --no-cache-dir -r requirements.txt && python -m pip check
ENV PYTHONPATH=/console/src PYTHONDONTWRITEBYTECODE=1
COPY src src
COPY migrations migrations
COPY alembic.ini .
CMD ["python", "-m", "flask", "--app", "strider_console.api", "run", "--no-reload"]
