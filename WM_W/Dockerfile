# Obraz Dockera dla WM_W (Release 2). Ten sam schemat co pozostałe moduły Pythona.
# Klucze (WM_OPENWEATHER_KEY, WM_API_KEY) przychodzą ze zmiennych środowiskowych, nie z obrazu.
# Plik miast (menu "c") leży na wolumenie /data, więc zmiany przetrwają restart kontenera.
# Build from the repo root:  docker build -f WM_W/Dockerfile -t wm-w .
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.12.23 /uv /bin/uv

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH" \
    WM_CITIES=/data/cities.json

COPY . .
RUN uv sync --frozen --no-dev --package wm-w && mkdir -p /data

VOLUME /data
STOPSIGNAL SIGINT
ENTRYPOINT ["WM_W"]
