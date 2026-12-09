// WM_Front (Release 2): publiczna strona WWW systemu, tylko do podglądu.
// Serwer bez żadnych pakietów npm – wbudowany moduł `http` i globalny `fetch` (Node >= 18):
//   GET /             -> index.html (strona sama co sekundę pyta /api/...)
//   GET /api/<ścieżka> -> przekazane do API_Central (<API_CENTRAL_URL>/<ścieżka>) – proxy.
// Przeglądarka rozmawia więc tylko z Frontem (ten sam adres, bez CORS), a WSZYSTKIE dane
// pochodzą z API_Central – Front nie zna Kafki ani bazy. Proxy przepuszcza wyłącznie GET:
// z publicznej strony nie da się niczego zmienić (alerty pogodowe pisze tylko WM_W z kluczem).
// API_Central nie odpowiada -> 502 {"error": "API_Central not available"}, a strona
// pokazuje baner; Front działa dalej i sam wraca, gdy API_Central wstanie.
import { readFile } from "node:fs/promises";
import http from "node:http";

const PORT = Number(process.env.PORT ?? 3000); // Railway gives the port in $PORT
const API_CENTRAL_URL = (process.env.API_CENTRAL_URL ?? "http://localhost:8000").replace(/\/+$/, "");
const TIMEOUT_MS = 3000; // don't let a hanging API_Central hang the page
const PAGE = new URL("./index.html", import.meta.url);

// Wysyła odpowiedź z treścią i nagłówkami.
function reply(res, code, type, body) {
  res.writeHead(code, { "Content-Type": type, "Cache-Control": "no-store" });
  res.end(body);
}

// /api/stations?x -> GET <API_CENTRAL_URL>/stations?x; odpowiedź (kod + JSON) przekazana dalej.
async function proxy(req, res) {
  const target = API_CENTRAL_URL + req.url.slice("/api".length);
  try {
    const answer = await fetch(target, { signal: AbortSignal.timeout(TIMEOUT_MS) });
    reply(res, answer.status, "application/json", await answer.text());
  } catch {
    reply(res, 502, "application/json", JSON.stringify({ error: "API_Central not available" }));
  }
}

const server = http.createServer(async (req, res) => {
  if (req.method !== "GET") {
    reply(res, 405, "text/plain", "read-only: only GET");
  } else if (req.url === "/" || req.url === "/index.html") {
    reply(res, 200, "text/html; charset=utf-8", await readFile(PAGE)); // read each time: edit and reload
  } else if (req.url.startsWith("/api/")) {
    await proxy(req, res);
  } else {
    reply(res, 404, "text/plain", "not found");
  }
});

server.listen(PORT, () => {
  console.log(`[WM_Front] http://localhost:${PORT} -> API_Central at ${API_CENTRAL_URL}`);
});

// Ctrl+C / docker stop: krótki komunikat zamiast śladu stosu.
for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, () => {
    console.log("[WM_Front] stopped");
    process.exit(0);
  });
}
