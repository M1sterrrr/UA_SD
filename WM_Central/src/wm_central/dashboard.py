# Dashboard WWW Central (domyślnie port 8080). Serwuje stronę dashboard.html, która co
# sekundę pyta GET /api/state (stan stacji + ostatnie prośby), a przyciski wysyła jako
# POST /api/command (te same komendy co konsola admina). Tylko biblioteka standardowa
# (http.server), bez frameworka.
"""CENTRAL's web dashboard: one HTML page, a JSON endpoint it polls every second,
and a command endpoint for its buttons."""

import base64
import hmac
import json
import os
import time
from http.server import BaseHTTPRequestHandler
from pathlib import Path

from confluent_kafka import Producer

from wm_central import admin, kafka_handler
from wm_central.stations import StationTable
from wm_common.net import DualStackHTTPServer
from wm_common.states import WSState

PAGE = Path(__file__).with_name("dashboard.html")  # lives next to this file
# Release 2: w chmurze panel admina ma publiczny adres, więc z WM_ADMIN_PASSWORD wymaga
# logowania (HTTP Basic: przeglądarka sama pokaże okienko; użytkownik "admin"). Bez tej
# zmiennej (lokalnie) działa jak dotąd, bez hasła. Hasło idzie w nagłówku – na Railway
# przez HTTPS domeny, więc nie jawnym tekstem.
ADMIN_PASSWORD = os.environ.get("WM_ADMIN_PASSWORD", "")


# Tworzy klasę obsługującą żądania HTTP. Serwer tworzy nowy obiekt Handler dla
# każdego żądania, więc wspólne obiekty (tabela, producent, czas startu) są przekazywane
# przez domknięcie (closure), a nie przez konstruktor.
def make_handler(
    table: StationTable, producer: Producer, started: float
) -> type[BaseHTTPRequestHandler]:
    """Build the request handler class. The server creates one handler object per
    request, so the shared things (table, producer, start time) come in through
    this closure."""

    class Handler(BaseHTTPRequestHandler):
        # Sprawdza nagłówek Authorization: Basic base64("admin:<hasło>"), porównanie
        # w stałym czasie. Zły/brak -> 401 z WWW-Authenticate (okienko logowania).
        def logged_in(self) -> bool:
            if not ADMIN_PASSWORD:
                return True
            expected = "Basic " + base64.b64encode(f"admin:{ADMIN_PASSWORD}".encode()).decode()
            given = self.headers.get("Authorization", "")
            if hmac.compare_digest(given.encode(), expected.encode()):
                return True
            self.send_response(401)
            self.send_header("WWW-Authenticate", 'Basic realm="WM_Central admin"')
            self.send_header("Content-Length", "0")
            self.end_headers()
            return False

        # GET "/" -> plik HTML; GET "/api/state" -> JSON z czasem działania, liczbą
        # połączonych stacji, table.details() i kafka_handler.recent_requests; inne -> 404.
        def do_GET(self) -> None:
            if not self.logged_in():
                return
            if self.path == "/":
                self.reply(200, "text/html; charset=utf-8", PAGE.read_bytes())
            elif self.path == "/api/state":
                stations = table.details()
                state = {
                    "central": {
                        "uptime": int(time.monotonic() - started),
                        "connected": sum(s["state"] != WSState.DISCONNECTED
                                         for s in stations),
                    },
                    "stations": stations,
                    "requests": list(kafka_handler.recent_requests),
                }
                self.reply(200, "application/json", json.dumps(state).encode())
            else:
                self.reply(404, "text/plain", b"not found")

        # POST /api/command z JSON-em {"command": "block WS2"}: przekazuje tekst do
        # admin.run_command (dokładnie jak konsola) i odsyła listę wyników. Zły JSON -> 400.
        def do_POST(self) -> None:
            """The buttons: {"command": "block WS2"} -> {"results": ["WS2: blocked"]}"""
            if not self.logged_in():
                return
            if self.path != "/api/command":
                self.reply(404, "text/plain", b"not found")
                return
            try:
                length = int(self.headers.get("Content-Length", 0))
                command = json.loads(self.rfile.read(length))["command"]
                if not isinstance(command, str):
                    raise TypeError("command must be text")
            except (ValueError, KeyError, TypeError):
                self.reply(400, "text/plain", b'expected {"command": "..."}')
                return
            # same as the console; the browser's IP goes to the audit log
            results = admin.run_command(command, table, producer, self.client_address[0])
            for result in results:
                print(f"[WM_Central] dashboard: {result}")
            self.reply(200, "application/json", json.dumps({"results": results}).encode())

        # Pomocnik: wysyła kod statusu, nagłówki (typ i długość treści) i samą treść.
        def reply(self, code: int, content_type: str, body: bytes) -> None:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        # Nadpisane, żeby serwer nie wypisywał linii przy każdym żądaniu (strona pyta co sekundę).
        def log_message(self, format: str, *args) -> None:
            pass  # don't print a line for every request (the page asks every second)

    return Handler


# Wątek dashboardu (startowany w run()): ThreadingHTTPServer obsługuje każde żądanie
# w osobnym wątku i działa w nieskończoność.
def serve(port: int, table: StationTable, producer: Producer) -> None:
    """Runs in its own thread. ThreadingHTTPServer answers each request in a new thread."""
    handler = make_handler(table, producer, time.monotonic())
    httpd = DualStackHTTPServer(("::", port), handler)  # IPv4 + IPv6
    print(f"[WM_Central] dashboard on http://localhost:{port}")
    httpd.serve_forever()
