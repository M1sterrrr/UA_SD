# Obraz Dockera dla WM_Registry (Release 2). Ten sam schemat co WM_Central: cały workspace,
# instalacja tylko tego pakietu (uv sync --package), komenda pakietu jako ENTRYPOINT.
# Baza zarejestrowanych stacji leży na wolumenie /data. Certyfikat TLS NIE jest w obrazie
# (.dockerignore): podaje się go z zewnątrz (WM_TLS_CERT / WM_TLS_KEY, w compose: ./certs).
# Build from the repo root:  docker build -f WM_Registry/Dockerfile -t wm-registry .
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.12.23 /uv /bin/uv

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH" \
    WM_REGISTRY_DB=/data/registry.db

COPY . .
RUN uv sync --frozen --no-dev --package wm-registry && mkdir -p /data

VOLUME /data
EXPOSE 8443
STOPSIGNAL SIGINT
ENTRYPOINT ["WM_Registry"]
