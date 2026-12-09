# API_Central (Release 2): osobny proces (komenda API_Central), REST nad stanem Central.
# Nie ma własnej bazy ani dostępu do bazy Central (na Railway każdy serwis ma swój dysk):
# wątek Kafki czyta snapshot STATE, który Central publikuje co 1 s w wm.central.state
# (kafka_handler.publish_state), i trzyma w pamięci tylko NAJNOWSZY. Front (M17) pyta
# API_Central, a nie Central – więc awaria API_Central nie dotyka podlewania.
#
# Endpointy (wszystkie JSON):
#   GET    /status             czy Central odpowiada (wiek ostatniego snapshotu)
#   GET    /stations           wszystkie stacje (stan, region, klucz: tylko odcisk, błąd)
#   GET    /stations/<id>      jedna stacja
#   GET    /irrigations        trwające podlewania
#   GET    /operators          operatorzy + ich ostatnia prośba (z IP)
#   GET    /requests           ostatnie prośby z werdyktem
#   GET    /events             ostatnie zdarzenia z logu audytowego
#   GET    /weather            ostatnie dane pogodowe od WM_W dla każdej stacji + "wm_w_age"
#                              (ile s temu WM_W ostatnio coś przysłał; null = nigdy)
#   PUT    /weather/<ws_id>    WM_W: dane pogodowe / alert -> WEATHER w wm.central.weather
#   DELETE /weather/<ws_id>    WM_W: odwołanie alertu (WEATHER z alert=false)
# Odpowiedź GET: {"central": "OK" albo "WM_Central not responding", "updated": czas
# snapshotu, "data": ...}. Snapshot starszy niż 5 s = Central nie działa: dane zostają
# (ostatnie znane), ale z tym komunikatem. Zapis (PUT/DELETE) tylko z nagłówkiem
# X-API-Key = $WM_API_KEY – inaczej każdy mógłby wyłączać stacje fałszywym alertem.
"""API_Central: REST API over the system state that WM_Central publishes on Kafka."""
import argparse
import hmac
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler

from confluent_kafka import KafkaException, Producer

from wm_common import kafka_msgs as km
from wm_common.cli import host_port
from wm_common.net import DualStackHTTPServer

RETRY_DELAY = 3.0  # seconds between attempts to reach Kafka
STALE_AFTER = 5.0  # a snapshot older than this: Central is not responding
CENTRAL_DOWN = "WM_Central not responding"

# Ostatni snapshot i chwila jego odbioru (time.monotonic) oraz ostatnie dane pogodowe
# od WM_W ({ws_id: {...}}). Pisze wątek Kafki / żądania PUT, czytają wątki HTTP -> blokada.
_lock = threading.Lock()
_latest: dict = {"state": None, "received": 0.0}
_weather: dict[str, dict] = {}
_last_weather = {"received": 0.0}  # time.monotonic() of WM_W's latest PUT/DELETE


# Wątek: łączy się z Kafką (ponawia co 3 s, jak Central), czyta partycję 0 tematu
# wm.central.state (assign_region, jak FO i silnik) od końca i podmienia _latest przy
# każdej wiadomości STATE. Starych snapshotów nie potrzebujemy: następny przyjdzie za 1 s.
def follow_state(broker: tuple[str, int]) -> None:
    """Runs in its own thread: keep the newest state snapshot from WM_Central."""
    while True:
        try:
            consumer = km.new_consumer(broker, "api-central")
            km.assign_region(consumer, [km.CENTRAL_STATE], km.CENTRAL_REGION)
            break
        except KafkaException as e:
            print(f"[API_Central] Kafka not reachable ({e}), retrying in {RETRY_DELAY:.0f} s")
            time.sleep(RETRY_DELAY)
    print(f"[API_Central] listening on {km.CENTRAL_STATE}")
    was_up = None  # print only when Central's status changes
    while True:
        msg = km.poll(consumer)
        if msg is not None and msg["type"] == km.MsgType.STATE:
            with _lock:
                _latest["state"], _latest["received"] = msg, time.monotonic()
        up = central_status() == "OK"
        if up != was_up:
            print("[API_Central] WM_Central is up" if up else f"[API_Central] {CENTRAL_DOWN}")
            was_up = up


# "OK", gdy ostatni snapshot przyszedł mniej niż 5 s temu, inaczej komunikat o awarii.
def central_status() -> str:
    with _lock:
        fresh = (_latest["state"] is not None
                 and time.monotonic() - _latest["received"] < STALE_AFTER)
    return "OK" if fresh else CENTRAL_DOWN


# Odpowiedź GET dla części snapshotu `part` (np. "stations"). Bez żadnego snapshotu
# (Central jeszcze nie wysłał nic od startu API) -> data = None.
def answer(part: str):
    with _lock:
        state = _latest["state"]
    return {"central": central_status(),
            "updated": state["time"] if state else None,
            "data": state[part] if state else None}


# Klasa obsługująca żądania HTTP (wzór: dashboard.py i WM_Registry); producent Kafki
# i klucz API przychodzą przez domknięcie.
def make_handler(producer: Producer, api_key: str) -> type[BaseHTTPRequestHandler]:

    class Handler(BaseHTTPRequestHandler):
        # "/stations/WS2?x=1" -> ["stations", "WS2"]
        def parts(self) -> list[str]:
            return [p for p in self.path.split("?")[0].split("/") if p]

        def do_GET(self) -> None:
            parts = self.parts()
            if parts == ["status"]:
                with _lock:
                    received = _latest["received"]
                age = round(time.monotonic() - received, 1) if received else None
                self.reply(200, {"api_central": "OK", "central": central_status(),
                                 "snapshot_age": age})
            elif parts == ["weather"]:
                # copy under the lock, then answer: central_status() takes the lock
                # itself, and a threading.Lock can't be taken twice by one thread
                with _lock:
                    weather, received = dict(_weather), _last_weather["received"]
                age = round(time.monotonic() - received, 1) if received else None
                self.reply(200, {"central": central_status(), "wm_w_age": age,
                                 "data": weather})
            elif len(parts) == 1 and parts[0] in ("stations", "irrigations", "operators",
                                                  "requests", "events"):
                self.reply(200, answer(parts[0]))
            elif len(parts) == 2 and parts[0] == "stations":
                result = answer("stations")
                station = next((s for s in result["data"] or [] if s["id"] == parts[1]),
                               None)
                if station is None:
                    self.reply(404, {**result, "data": None,
                                     "error": f"station {parts[1]} is not known"})
                else:
                    self.reply(200, {**result, "data": station})
            else:
                self.reply(404, {"error": "not found"})

        # PUT /weather/<ws_id> {"alert": true/false, "city", "temp", "description",
        # "error"}: zapamiętuje dane (GET /weather) i przekazuje je Central w WEATHER.
        def do_PUT(self) -> None:
            parts = self.parts()
            if len(parts) != 2 or parts[0] != "weather":
                self.reply(404, {"error": "not found"})
                return
            if not self.authorized():
                return
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length))
                if not isinstance(body, dict) or not isinstance(body.get("alert"), bool):
                    raise TypeError("alert must be true or false")
            except (ValueError, TypeError):
                self.reply(400, {"error": 'expected {"alert": true/false, "city": "...", '
                                          '"temp": ..., "description": "..."}'})
                return
            self.send_weather(parts[1], body)

        # DELETE /weather/<ws_id>: alert odwołany (dobra pogoda wróciła).
        def do_DELETE(self) -> None:
            parts = self.parts()
            if len(parts) != 2 or parts[0] != "weather":
                self.reply(404, {"error": "not found"})
                return
            if self.authorized():
                self.send_weather(parts[1], {"alert": False})

        # Wspólna część PUT i DELETE: tylko znane pola, czas odbioru, WEATHER do Central.
        def send_weather(self, ws_id: str, body: dict) -> None:
            report = {k: body.get(k) for k in ("alert", "city", "temp", "description",
                                               "error")}
            report["time"] = time.strftime("%Y-%m-%d %H:%M:%S")
            with _lock:
                _weather[ws_id] = report
                _last_weather["received"] = time.monotonic()
            # + the sender's IP (WM_W) for Central's audit log
            km.publish(producer, km.CENTRAL_WEATHER, km.CENTRAL_REGION, ws_id,
                       km.MsgType.WEATHER, ws_id=ws_id, ip=self.client_address[0], **report)
            print(f"[API_Central] weather {ws_id} from {self.client_address[0]}: "
                  f"{'ALERT' if report['alert'] else 'ok'} {report['city'] or ''}")
            self.reply(200, {"ws_id": ws_id, **report})

        # Nagłówek X-API-Key, porównany w stałym czasie (jak X-Registry-Key). Zły -> 401.
        def authorized(self) -> bool:
            given = self.headers.get("X-API-Key", "")
            if hmac.compare_digest(given.encode(), api_key.encode()):
                return True
            print(f"[API_Central] {self.client_address[0]}: rejected (no/bad X-API-Key)")
            self.reply(401, {"error": "missing or wrong X-API-Key"})
            return False

        # Pomocnik: kod statusu + obiekt zamieniony na JSON.
        def reply(self, code: int, data) -> None:
            body = json.dumps(data).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        # Bez linii przy każdym żądaniu (Front pyta co sekundę).
        def log_message(self, format: str, *args) -> None:
            pass

    return Handler


# Start: port HTTP (argument albo $PORT – Railway, domyślnie 8000), broker Kafki
# (argument albo $WM_KAFKA), klucz zapisu $WM_API_KEY (obowiązkowy). Tematy muszą
# istnieć przed publikacją WEATHER – ensure_topics robi new_consumer w wątku Kafki.
def run() -> None:
    parser = argparse.ArgumentParser(prog="API_Central")
    parser.add_argument("port", type=int, nargs="?",
                        default=int(os.environ.get("PORT", "8000")),
                        help="HTTP port (default: $PORT or 8000)")
    parser.add_argument("broker", type=host_port, nargs="?",
                        default=os.environ.get("WM_KAFKA"),
                        help="Kafka bootstrap server HOST:PORT (default: $WM_KAFKA)")
    args = parser.parse_args()
    if args.broker is None:
        parser.error("no Kafka broker: pass HOST:PORT or set WM_KAFKA")
    api_key = os.environ.get("WM_API_KEY")
    if not api_key:
        parser.error("set WM_API_KEY: the secret WM_W sends in X-API-Key")

    threading.Thread(target=follow_state, args=(args.broker,), daemon=True).start()
    producer = km.make_producer(args.broker)
    # IPv4 + IPv6: on Railway the Front reaches us over the private network
    httpd = DualStackHTTPServer(("::", args.port), make_handler(producer, api_key))
    print(f"[API_Central] listening on http://localhost:{args.port}")
    httpd.serve_forever()


# Funkcja uruchamiana komendą API_Central; Ctrl+C kończy bez śladu stosu.
def main() -> None:
    try:
        run()
    except KeyboardInterrupt:
        print("[API_Central] stopped (Ctrl+C)")
