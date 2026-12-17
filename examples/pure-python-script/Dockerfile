FROM python:3.12.11-slim-bookworm

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    STRIDER_PROJECT_ROOT=/app \
    PYTHONPATH=/app

# 安装与 Console 发布清单一致的 strider 与 strider-console 运行时依赖后，
# 在 CI 构建期执行 scripts/build-script-release 生成不可变 _strider_script_entries.py。
COPY manifest.yaml ./manifest.yaml
COPY scripts ./scripts
COPY _strider_script_entries.py ./_strider_script_entries.py
COPY baked.json /etc/strider-worker/baked.json
