# WM_Registry (Release 2): serwer REST, w którym stacje (WM_WS_M) się rejestrują i dostają
# token. Tym tokenem stacja uwierzytelnia się potem w Central (od M6). Tylko biblioteka
# standardowa (http.server) – tak samo jak dashboard Central.
#
# Endpointy (wszystkie JSON):
#   PUT    /stations/<id>   {"location": "Alicante", "region": "NORTE"} -> nowy token
#   GET    /stations        lista zarejestrowanych stacji (bez tokenów)
#   GET    /stations/<id>   jedna stacja
#   DELETE /stations/<id>   wyrejestrowanie
#   POST   /auth            {"ws_id": "WS2", "token": "..."} – czy token jest ważny (pyta Central)
# Kanał jest bezpieczny: z WM_TLS_CERT i WM_TLS_KEY serwer mówi HTTPS (TLS), więc token
# i dane stacji nigdy nie lecą jawnym tekstem (certyfikat tworzy certs/make_certs.sh).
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
import ssl
import time
from http.server import BaseHTTPRequestHandler

from wm_common.net import DualStackHTTPServer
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
        "expires_at": row["expires"],  # the same as unix time: Central's cache compares it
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

        # POST /auth {"ws_id", "token"}: tak Central sprawdza stację przy AUTH (od M6).
        # 200 + lokalizacja i region, gdy token pasuje i jest ważny; 404, gdy stacja nie
        # jest zarejestrowana; 401, gdy token jest zły albo wygasł (powód w "error" –
        # Central przekaże go monitorowi). Porównujemy SKRÓTY tokenów (token nie jest
        # w bazie), compare_digest – w stałym czasie.
        def do_POST(self) -> None:
            if not self.authorized():
                return
            if self.parts() != ["auth"]:
                self.reply(404, {"error": "not found"})
                return
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length))
                ws_id, token = str(body["ws_id"]), str(body["token"])
            except (ValueError, KeyError, TypeError):
                self.reply(400, {"error": 'expected {"ws_id": "...", "token": "..."}'})
                return
            conn = db.connect()
            try:
                row = db.get_station(conn, ws_id)
            finally:
                conn.close()

            if row is None:
                code, data = 404, {"error": "station not registered"}
            elif not hmac.compare_digest(hash_token(token), row["token_hash"]):
                code, data = 401, {"error": "invalid token"}
            elif row["expires"] <= time.time():
                code, data = 401, {"error": "token expired"}
            else:
                code, data = 200, public(row)
            print(f"[WM_Registry] auth {ws_id} from {self.client_address[0]}: "
                  f"{data.get('error', 'OK')}")
            self.reply(code, data)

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


# Owija gniazdo serwera w TLS: certyfikat (cert.pem) i klucz prywatny (key.pem) serwera.
# do_handshake_on_connect=False: uzgadnianie TLS nie dzieje się w accept() (wątek główny
# – jeden powolny klient zablokowałby wszystkich), tylko przy pierwszym odczycie,
# już w wątku tego żądania. Klient bez TLS (zwykłe http://) dostaje błąd uzgadniania.
def use_tls(httpd: DualStackHTTPServer, cert: str, key: str) -> None:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)  # TLS 1.2+ only, safe defaults
    context.load_cert_chain(cert, key)
    httpd.socket = context.wrap_socket(httpd.socket, server_side=True,
                                       do_handshake_on_connect=False)


# Start: port (argument albo $PORT – tak podaje go Railway – domyślnie 8443), klucz API
# z $WM_REGISTRY_KEY (bez niego nie startujemy: Registry bez kontroli dostępu byłby
# otwarty dla każdego), baza, TLS (gdy podano certyfikat), potem serwer działa
# w nieskończoność. Na Railway TLS robi sam Railway (publiczna domena https://...),
# a do kontenera dociera już zwykłe HTTP – wtedy WM_TLS_CERT nie ustawiamy.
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
    # IPv4 + IPv6: on Railway Central reaches us over the private network
    httpd = DualStackHTTPServer(("::", args.port), make_handler(api_key))
    # a client that fails the TLS handshake: one line instead of a whole traceback
    httpd.handle_error = lambda request, client_address: print(
        f"[WM_Registry] {client_address[0]}: connection failed (not HTTPS / untrusted certificate?)")
    cert, key = os.environ.get("WM_TLS_CERT"), os.environ.get("WM_TLS_KEY")
    if cert and key:
        use_tls(httpd, cert, key)
        scheme = "https"
    else:
        scheme = "http"
        print("[WM_Registry] WARNING: no WM_TLS_CERT/WM_TLS_KEY, serving plain HTTP")
    print(f"[WM_Registry] database {db.DB_PATH}, tokens valid {TOKEN_TTL} s")
    print(f"[WM_Registry] listening on {scheme}://localhost:{args.port}")
    httpd.serve_forever()


# Funkcja uruchamiana komendą WM_Registry; Ctrl+C kończy bez śladu stosu.
def main() -> None:
    try:
        run()
    except KeyboardInterrupt:
        print("[WM_Registry] stopped (Ctrl+C)")
