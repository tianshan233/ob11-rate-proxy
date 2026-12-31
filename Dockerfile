ARG PYTHON_IMAGE=python:3.11-slim
FROM ${PYTHON_IMAGE}

ARG PIP_INDEX_URL=""

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

RUN if [ -n "${PIP_INDEX_URL}" ]; then \
      pip install --no-cache-dir -i "${PIP_INDEX_URL}" "websockets>=15,<18"; \
    else \
      pip install --no-cache-dir "websockets>=15,<18"; \
    fi

COPY --chmod=0644 proxy.py /app/proxy.py

USER nobody

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD python3 -c "import json, os, urllib.request; cfg=json.load(open(os.environ.get('PROXY_CONFIG','/app/config.json'),encoding='utf-8')); port=cfg['channels'][0]['listen_port']; opener=urllib.request.build_opener(urllib.request.ProxyHandler({})); opener.open(f'http://127.0.0.1:{port}/healthz', timeout=3)" || exit 1

ENTRYPOINT ["python3", "/app/proxy.py", "/app/config.json"]
