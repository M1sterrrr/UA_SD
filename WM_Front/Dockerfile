# Obraz Dockera dla WM_Front (Release 2): sam Node, bez pakietów npm, więc kopiujemy tylko
# dwa pliki. Adres API_Central podaje zmienna API_CENTRAL_URL, port – PORT (domyślnie 3000).
# Build from the repo root:  docker build -f WM_Front/Dockerfile -t wm-front .
FROM node:22-slim

WORKDIR /app
COPY WM_Front/package.json WM_Front/server.js WM_Front/index.html ./

ENV PORT=3000
EXPOSE 3000
# server.js handles SIGINT/SIGTERM itself (a short message, then exit)
STOPSIGNAL SIGINT
ENTRYPOINT ["node", "server.js"]
