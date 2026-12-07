# WM_Registry (Release 2): serwer REST, w którym stacje (WM_WS_M) się rejestrują i dostają
# token. Tym tokenem stacja uwierzytelnia się potem w Central (od M6). Tylko biblioteka
# standardowa (http.server) – tak samo jak dashboard Central.
#
# Endpointy (wszystkie JSON):
#   PUT    /stations/<id>   {"location": "Alicante", "region": "NORTE"} -> nowy token
#   GET    /stations        lista zarejestrowanych stacji (bez tokenów)
#   GET    /stations/<id>   jedna stacja
#   DELETE /stations/<id>   wyrejestrowanie
# Dostęp mają tylko uwierzytelnieni klienci: każde żądanie musi mieć nagłówek
# X-Registry-Key równy tajnemu kluczowi WM_REGISTRY_KEY (zmienna środowiskowa, nie w kodzie).
# Brak / zły klucz -> 401. Dzięki temu Registry działa też z curl i Postmana (z kluczem).
"""WM_Registry: REST API where water stations register and receive their token."""
import argparse
import hashlib
import hmac
import json
import os
import re
import secrets
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from wm_common.regions import REGIONS
from wm_registry import db

TOKEN_TTL = int(os.environ.get("WM_TOKEN_TTL", "3600"))  # seconds a token stays valid
# ID trafia potem do ramek gniazd (AUTH#<id>#...), więc nie może zawierać "#" ani spacji
VALID_ID = re.compile(r"[A-Za-z0-9_-]{1,20}")


# Skrót SHA-256 tokenu (tekst hex). W bazie jest tylko on; przy weryfikacji (M4)
# liczymy skrót podanego tokenu i porównujemy skróty.
def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


# Wiersz bazy -> słownik do odpowiedzi JSON. Skrót tokenu nigdy nie wychodzi na zewnątrz;
# klient widzi tylko, do kiedy token jest ważny i czy jeszcze jest ważny.
def public(row) -> dict:
    return {
        "id": row["id"],
        "location": row["location"],
        "region": row["region"],
        "registered": row["registered"],
        "expires": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(row["expires"])),
        "token_valid": row["expires"] > time.time(),
    }


# Klasa obsługująca żądania HTTP; `api_key` przychodzi przez domknięcie (jak w dashboard.py).
def make_handler(api_key: str) -> type[BaseHTTPRequestHandler]:

    class Handler(BaseHTTPRequestHandler):
        # Ścieżka "/stations/WS2" -> ["stations", "WS2"] (bez pustych kawałków i bez "?...").
        def parts(self) -> list[str]:
            return [p for p in self.path.split("?")[0].split("/") if p]

        # Sprawdza nagłówek X-Registry-Key. compare_digest porównuje w stałym czasie
        # (po czasie odpowiedzi nie da się zgadywać klucza znak po znaku). Zły -> 401.
        def authorized(self) -> bool:
            given = self.headers.get("X-Registry-Key", "")
            if hmac.compare_digest(given.encode(), api_key.encode()):
                return True
            print(f"[WM_Registry] {self.client_address[0]}: rejected (no/bad X-Registry-Key)")
            self.reply(401, {"error": "missing or wrong X-Registry-Key"})
            return False

        # GET /stations -> lista; GET /stations/<id> -> jedna stacja albo 404.
        def do_GET(self) -> None:
            if not self.authorized():
                return
            parts = self.parts()
            conn = db.connect()
            try:
                if parts == ["stations"]:
                    self.reply(200, [public(r) for r in db.list_stations(conn)])
                elif len(parts) == 2 and parts[0] == "stations":
                    row = db.get_station(conn, parts[1])
                    if row is None:
                        self.reply(404, {"error": f"station {parts[1]} is not registered"})
                    else:
                        self.reply(200, public(row))
                else:
                    self.reply(404, {"error": "not found"})
            finally:
                conn.close()

        # PUT /stations/<id> {"location", "region"}: rejestracja (albo ponowna – stary
        # token przestaje działać). Odpowiedź zawiera token JEDEN raz: Registry go nie
        # przechowuje, więc stacja musi go zapisać u siebie.
        def do_PUT(self) -> None:
            if not self.authorized():
                return
            parts = self.parts()
            if len(parts) != 2 or parts[0] != "stations":
                self.reply(404, {"error": "not found"})
                return
            ws_id = parts[1]
            if not VALID_ID.fullmatch(ws_id):
                self.reply(400, {"error": "station id: letters, digits, '-' or '_' only"})
                return
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length))
                location, region = str(body["location"]).strip(), str(body["region"]).upper()
            except (ValueError, KeyError, TypeError):
                self.reply(400, {"error": 'expected {"location": "...", "region": "..."}'})
                return
            if not location or "#" in location:
                self.reply(400, {"error": "location must be non-empty and without '#'"})
                return
            if region not in REGIONS:
                self.reply(400, {"error": f"region must be one of {', '.join(REGIONS)}"})
                return

            token = secrets.token_urlsafe(32)  # random, impossible to guess
            expires = time.time() + TOKEN_TTL
            conn = db.connect()
            try:
                created = db.save_station(conn, ws_id, location, region,
                                          hash_token(token), expires)
                row = db.get_station(conn, ws_id)
            finally:
                conn.close()
            print(f"[WM_Registry] {ws_id} {'registered' if created else 're-registered'} "
                  f"({location}, {region}) from {self.client_address[0]}")
            self.reply(201 if created else 200, {**public(row), "token": token})

        # DELETE /stations/<id>: wyrejestrowanie (token przestaje istnieć) albo 404.
        def do_DELETE(self) -> None:
            if not self.authorized():
                return
            parts = self.parts()
            if len(parts) != 2 or parts[0] != "stations":
                self.reply(404, {"error": "not found"})
                return
            conn = db.connect()
            try:
                deleted = db.delete_station(conn, parts[1])
            finally:
                conn.close()
            if deleted:
                print(f"[WM_Registry] {parts[1]} unregistered from {self.client_address[0]}")
                self.reply(200, {"id": parts[1], "unregistered": True})
            else:
                self.reply(404, {"error": f"station {parts[1]} is not registered"})

        # Pomocnik: kod statusu + obiekt zamieniony na JSON.
        def reply(self, code: int, data) -> None:
            body = json.dumps(data).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        # Bez domyślnej linii na każde żądanie: wypisujemy własne, czytelniejsze.
        def log_message(self, format: str, *args) -> None:
            pass

    return Handler


# Start: port (argument albo $PORT – tak podaje go Railway – domyślnie 8443), klucz API
# z $WM_REGISTRY_KEY (bez niego nie startujemy: Registry bez kontroli dostępu byłby
# otwarty dla każdego), baza, potem serwer działa w nieskończoność.
def run() -> None:
    parser = argparse.ArgumentParser(prog="WM_Registry")
    parser.add_argument("port", type=int, nargs="?",
                        default=int(os.environ.get("PORT", "8443")),
                        help="HTTP port (default: $PORT or 8443)")
    args = parser.parse_args()
    api_key = os.environ.get("WM_REGISTRY_KEY")
    if not api_key:
        parser.error("set WM_REGISTRY_KEY: the secret clients send in X-Registry-Key")

    db.connect().close()  # create the database file and table now, not on the 1st request
    httpd = ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(api_key))
    print(f"[WM_Registry] database {db.DB_PATH}, tokens valid {TOKEN_TTL} s")
    print(f"[WM_Registry] listening on http://localhost:{args.port}")
    httpd.serve_forever()


# Funkcja uruchamiana komendą WM_Registry; Ctrl+C kończy bez śladu stosu.
def main() -> None:
    try:
        run()
    except KeyboardInterrupt:
        print("[WM_Registry] stopped (Ctrl+C)")
