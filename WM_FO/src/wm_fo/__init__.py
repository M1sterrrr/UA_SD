# Aplikacja operatora polowego (WM_FO). Rozmawia WYŁĄCZNIE przez Kafkę i tylko z Central:
# wysyła IRRIGATION_REQUEST do wm.fo.requests, a z wm.fo.notifications czyta werdykty,
# listę stacji oraz telemetrię i podsumowania, które Central przekazuje od stacji.
# Czyta tylko partycję swojego regionu i zostawia wiadomości ze swoim request_id.
# Tryby: interaktywny ("WS2 30", "list") albo z pliku z prośbami.
import argparse
import time

from confluent_kafka import Consumer, Producer

from wm_common import kafka_msgs as km
from wm_common.cli import host_port
from wm_common.regions import REGIONS

ANSWER_TIMEOUT = 10.0  # seconds to wait for Central's verdict
SILENCE_TIMEOUT = 5.0  # seconds without telemetry before we stop watching
STATIONS_WAIT = 3.0  # Central broadcasts the station list every 2 s
FILE_PAUSE = 4.0  # PDF: wait 4 s after a request concludes before the next one
CATCH_UP_MAX = 5.0  # at most this long reading what we missed while we were down


# Czeka max `seconds` s na następną wiadomość o NASZEJ prośbie (zgodne request_id);
# cudze wiadomości pomija. Podstawa wait_for_verdict() i follow_irrigation().
def next_for_request(consumer: Consumer, request_id: str, seconds: float) -> dict | None:
    """Wait up to `seconds` for the next message about OUR request.
    Every other operator's messages are skipped."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        msg = km.poll(consumer, 0.5)
        if msg is not None and msg.get("request_id") == request_id:
            return msg
    return None


# Wypisuje kolejne REQUEST_STATUS od Central (RECEIVED, potem AUTHORIZED albo DENIED
# z powodem). True = zgoda. Brak odpowiedzi przez 10 s -> False (Central nie działa?).
def wait_for_verdict(consumer: Consumer, request_id: str) -> bool:
    """Print status updates until AUTHORIZED or DENIED. True if authorized."""
    while msg := next_for_request(consumer, request_id, ANSWER_TIMEOUT):
        if msg["type"] != km.MsgType.REQUEST_STATUS:
            continue
        reason = f" ({msg['reason']})" if msg["reason"] else ""
        print(f"[WM_FO] {request_id}: {msg['status']}{reason}")
        if msg["status"] != km.Status.RECEIVED:
            return msg["status"] == km.Status.AUTHORIZED
    print(f"[WM_FO] {request_id}: no answer from Central after {ANSWER_TIMEOUT:.0f} s")
    return False


# Po zgodzie wypisuje TELEMETRY ze stacji (co 1 s), aż przyjdzie FINISHED
# z podsumowaniem. 5 s ciszy = stacja padła, przestajemy czekać.
def follow_irrigation(consumer: Consumer, request_id: str) -> None:
    """Print the station's telemetry for our request until it FINISHES
    (or goes quiet, if the station died)."""
    while msg := next_for_request(consumer, request_id, SILENCE_TIMEOUT):
        if msg["type"] == km.MsgType.TELEMETRY:
            print(
                f"[WM_FO] {msg['ws_id']}: {msg['flow']} L/min, "
                f"{msg['volume']} L ({msg['elapsed']} s)"
            )
        elif msg["type"] == km.MsgType.FINISHED:
            print(
                f"[WM_FO] {request_id} FINISHED ({msg['reason']}): "
                f"{msg['volume']} L in {msg['duration']} s"
            )
            return
    print(f"[WM_FO] {request_id}: no news from the station for {SILENCE_TIMEOUT:.0f} s")


# Jedno podlewanie od początku do końca: nowe request_id -> publish IRRIGATION_REQUEST
# (z regionem operatora) -> wait_for_verdict -> (jeśli zgoda) follow_irrigation.
# Wołana z run_file i run_interactive.
def run_request(producer: Producer, consumer: Consumer, operator_id: str, region: str,
                ws_id: str, duration: int) -> None:
    """One irrigation from start to end: request, verdict, telemetry, summary."""
    request_id = km.new_request_id()
    km.publish(producer, km.FO_REQUESTS, region, operator_id, km.MsgType.IRRIGATION_REQUEST,
               request_id=request_id, operator_id=operator_id,
               ws_id=ws_id, duration=duration, region=region)
    print(f"[WM_FO] request {request_id} sent: {ws_id} for {duration} s")
    if wait_for_verdict(consumer, request_id):
        follow_irrigation(consumer, request_id)


# Po restarcie FO: dzięki trwałej grupie konsumenta Kafka najpierw oddaje zaległe
# wiadomości. Wypisuje wyniki naszych podlewań zakończonych w międzyczasie i dalej
# śledzi te, które jeszcze trwają. Wołana raz, na starcie, w run().
def catch_up(consumer: Consumer, operator_id: str) -> None:
    """After a restart Kafka first hands us everything we missed (our group remembers
    where we stopped reading). Show the results of our irrigations that finished
    meanwhile, and keep following the ones that are still running."""
    running = {}  # request_id -> ws_id: ours, started, not FINISHED yet
    deadline = time.monotonic() + CATCH_UP_MAX
    # the backlog is read in a burst; a quiet poll means we've reached "now". 1.5 s is
    # longer than the 1 s telemetry interval, so a watering of ours still running shows up
    while time.monotonic() < deadline and (msg := km.poll(consumer, 1.5)) is not None:
        if msg.get("operator_id") != operator_id:
            continue
        rid = msg["request_id"]
        if msg["type"] == km.MsgType.TELEMETRY or msg.get("status") == km.Status.AUTHORIZED:
            running[rid] = msg["ws_id"]
        elif msg["type"] == km.MsgType.FINISHED:
            running.pop(rid, None)
            print(f"[WM_FO] while you were away: {rid} at {msg['ws_id']} FINISHED "
                  f"({msg['reason']}): {msg['volume']} L in {msg['duration']} s")
    for rid, ws_id in running.items():
        print(f"[WM_FO] {rid} at {ws_id} is still watering, following it")
        follow_irrigation(consumer, rid)


# Czyta wiadomości przez ~3 s i zapamiętuje OSTATNIĄ listę STATIONS (Central rozsyła ją
# co 2 s w broadcast_stations), potem wypisuje wszystkie stacje i oznacza te dostępne
# w regionie operatora (tylko o nie może prosić).
def show_stations(consumer: Consumer, region: str) -> None:
    """Print the newest station list Central has broadcast."""
    stations = None
    deadline = time.monotonic() + STATIONS_WAIT
    while time.monotonic() < deadline:  # read for a while and keep the LAST list
        msg = km.poll(consumer, 0.5)
        if msg is not None and msg["type"] == km.MsgType.STATIONS:
            stations = msg["stations"]
    if stations is None:
        print("[WM_FO] no station list from Central (is it running?)")
        return
    print("[WM_FO] stations:")
    for s in stations:
        usable = s["state"] == "AVAILABLE" and s["region"] == region
        mark = "  <- available" if usable else ""
        print(f"[WM_FO]   {s['id']:<5} {s['region']:<7} {s['state']:<15} {s['location']}{mark}")


# "WS2 30" -> ("WS2", 30). Zły format -> ValueError (łapią go wywołujący).
def parse_request(line: str) -> tuple[str, int]:
    """"WS2 30" -> ("WS2", 30). Raises ValueError if the line is malformed."""
    ws_id, seconds = line.split()
    return ws_id, int(seconds)


# Tryb plikowy: każda linia "<ws_id> <sekundy>" to jedna prośba (puste linie i # pomijane).
# Prośby idą po kolei przez run_request, z przerwą 4 s między nimi (wymóg z PDF).
def run_file(path: str, producer: Producer, consumer: Consumer, operator_id: str,
             region: str) -> None:
    """Every line "<ws_id> <seconds>" is one request; blank lines and # comments skipped."""
    with open(path, encoding="utf-8") as f:
        lines = [ln.strip() for ln in f if ln.strip() and not ln.strip().startswith("#")]
    print(f"[WM_FO] {len(lines)} requests in {path}")
    for i, line in enumerate(lines, start=1):
        try:
            ws_id, duration = parse_request(line)
        except ValueError:
            print(f"[WM_FO] line {i}: {line!r} is not '<ws_id> <seconds>', skipped")
            continue
        print(f"[WM_FO] --- request {i}/{len(lines)} ---")
        run_request(producer, consumer, operator_id, region, ws_id, duration)
        if i < len(lines):
            print(f"[WM_FO] waiting {FILE_PAUSE:.0f} s before the next request")
            time.sleep(FILE_PAUSE)
    print("[WM_FO] all requests from the file done")


# Tryb interaktywny: "WS2 30" = prośba, "list" = lista stacji, pusta linia = koniec.
def run_interactive(producer: Producer, consumer: Consumer, operator_id: str,
                    region: str) -> None:
    print("[WM_FO] type: <ws_id> <seconds> (e.g. WS2 30), list, or an empty line to quit")
    while line := input("[WM_FO] > ").strip():
        if line == "list":
            show_stations(consumer, region)
            continue
        try:
            ws_id, duration = parse_request(line)
        except ValueError:
            print("[WM_FO] expected: <ws_id> <seconds>, or list")
            continue
        run_request(producer, consumer, operator_id, region, ws_id, duration)


# Start FO: argumenty (broker, ID operatora, region, opcjonalny plik), producent, TRWAŁY
# konsument "fo-<ID>" na partycji regionu w wm.fo.notifications, potem catch_up,
# lista stacji i tryb plikowy albo interaktywny. Na końcu zamyka konsumenta.
def run() -> None:
    parser = argparse.ArgumentParser(prog="WM_FO")
    parser.add_argument("broker", type=host_port, help="Kafka bootstrap server HOST:PORT")
    parser.add_argument("operator_id", help="ID of this operator")
    parser.add_argument("region", type=str.upper, choices=REGIONS,
                        help="the operator's region (must match Central's database)")
    parser.add_argument("file", nargs="?", help="optional file with irrigation requests")
    args = parser.parse_args()

    producer = km.make_producer(args.broker)
    # durable: one group per operator, so a restarted FO gets what it missed
    # (only one FO per operator ID: two would share, and fight over, the same group)
    consumer = km.new_consumer(args.broker, f"fo-{args.operator_id}", durable=True)
    # only our region's partition: the other regions' traffic never reaches us
    km.assign_region(consumer, [km.FO_NOTIFICATIONS], args.region, durable=True)
    print(f"[WM_FO] operator {args.operator_id} ({args.region}), Kafka at {args.broker}")
    try:
        catch_up(consumer, args.operator_id)
        show_stations(consumer, args.region)
        if args.file:
            run_file(args.file, producer, consumer, args.operator_id, args.region)
        else:
            run_interactive(producer, consumer, args.operator_id, args.region)
    finally:
        consumer.close()


# Funkcja uruchamiana komendą WM_FO; Ctrl+C kończy program bez śladu stosu (traceback).
def main() -> None:
    try:
        run()
    except KeyboardInterrupt:
        print("[WM_FO] stopped (Ctrl+C)")
