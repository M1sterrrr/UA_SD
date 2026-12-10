# Aplikacja operatora polowego (WM_FO). Rozmawia WYŁĄCZNIE przez Kafkę i tylko z Central:
# wysyła IRRIGATION_REQUEST do wm.fo.requests, a z wm.fo.notifications czyta werdykty,
# listę stacji oraz telemetrię i podsumowania, które Central przekazuje od stacji.
# Czyta tylko partycję swojego regionu. Kafkę czyta osobny wątek (Inbox), który przy
# okazji pilnuje, czy Central żyje (lista STATIONS co 2 s = sygnał życia).
# Tryby: interaktywny ("WS2 30", "list") albo z pliku z prośbami.
import argparse
import queue
import threading
import time

from confluent_kafka import Consumer, Producer

from wm_common import kafka_msgs as km
from wm_common.cli import host_port, my_ip
from wm_common.regions import REGIONS

ANSWER_TIMEOUT = 10.0  # seconds to wait for Central's verdict
STATIONS_WAIT = 3.0  # Central broadcasts the station list every 2 s
FILE_PAUSE = 4.0  # PDF: wait 4 s after a request concludes before the next one
CATCH_UP_MAX = 5.0  # at most this long reading what we missed while we were down
CENTRAL_TIMEOUT = 5.0  # no station list for this long (it comes every 2 s) = Central is down
# seconds without telemetry before we stop watching. Central relays the telemetry, so when
# it dies the telemetry and the station list stop TOGETHER: this must be longer than
# CENTRAL_TIMEOUT, so that we blame Central (not the station) in that case.
SILENCE_TIMEOUT = CENTRAL_TIMEOUT + 3.0
# after INTERRUPTED (the station failed while watering): how long we wait for its engine
# to come back and continue the watering (RESUMED) before we stop watching
RESUME_WAIT = 30.0


# Skrzynka odbiorcza FO. Konsumenta Kafki dotyka TYLKO wątek run() (jeden właściciel, jak
# gniazdo do Central w monitorze). Wątek główny (menu) czeka na input() i nie mógłby
# zauważyć, że Central zamilkł – dlatego pilnuje tego wątek Kafki:
# - STATIONS: zapamiętuje listę i czas; to sygnał życia Central (co 2 s),
# - wiadomość o prośbie, którą wątek główny śledzi (follow) -> kolejka `messages`,
# - FINISHED / INTERRUPTED / RESUMED naszej prośby, której nikt już nie śledzi ->
#   wypisuje od razu (spóźniony wynik, np. po awarii Central albo stacji), żeby nie zginął.
class Inbox:
    """Owns the Kafka consumer; tells the main thread about our requests
    and keeps track of whether Central is alive."""

    def __init__(self, consumer: Consumer, operator_id: str) -> None:
        self.consumer = consumer
        self.operator_id = operator_id
        self.messages: queue.Queue[dict] = queue.Queue()  # thread-safe, for the main thread
        self.stations: list[dict] | None = None  # the newest STATIONS list
        self.central_up: bool | None = None  # None = not heard yet
        self.last_heard = time.monotonic()  # when Central last spoke (start: now)
        self._following: set[str] = set()  # request IDs the main thread waits for
        self._lock = threading.Lock()  # guards _following (both threads use it)
        self.stop = threading.Event()  # tells run() to finish

    # Wątek główny: "chcę dostawać wiadomości o tej prośbie" / "już nie".
    def follow(self, request_id: str) -> None:
        with self._lock:
            self._following.add(request_id)

    def unfollow(self, request_id: str) -> None:
        with self._lock:
            self._following.discard(request_id)

    # Rozdziela jedną wiadomość (wołana tylko przez wątek Kafki).
    def _dispatch(self, msg: dict) -> None:
        if msg["type"] == km.MsgType.STATIONS:
            self.stations = msg["stations"]
            self.last_heard = time.monotonic()
            if self.central_up is False:
                print("[WM_FO] WM_Central is back: requests possible again")
            self.central_up = True
            return
        if msg.get("operator_id") != self.operator_id:
            return  # another operator of our region
        with self._lock:
            followed = msg.get("request_id") in self._following
        if followed:
            self.messages.put(msg)
        elif msg["type"] == km.MsgType.FINISHED:
            print(f"[WM_FO] result of {msg['request_id']} at {msg['ws_id']}: FINISHED "
                  f"({msg['reason']}): {msg['volume']} L in {msg['duration']} s")
        elif msg["type"] == km.MsgType.INTERRUPTED:
            print(f"[WM_FO] {msg['request_id']} at {msg['ws_id']}: INTERRUPTED "
                  f"(the station failed)")
        elif msg["type"] == km.MsgType.RESUMED:
            print(f"[WM_FO] {msg['request_id']} at {msg['ws_id']}: RESUMED at "
                  f"{msg['elapsed']}/{msg['duration']} s, the result will follow")

    # Ciało wątku Kafki: poll co 0,5 s, rozdział wiadomości i sprawdzenie, czy Central
    # nie milczy za długo (komunikat tylko przy ZMIANIE, jak w monitorze i silniku).
    # Na końcu zamyka konsumenta – robi to właściciel, nie inny wątek.
    def run(self) -> None:
        """Runs in its own thread: the only user of the Kafka consumer."""
        try:
            while not self.stop.is_set():
                msg = km.poll(self.consumer, 0.5)
                if msg is not None:
                    try:
                        self._dispatch(msg)
                    except KeyError as e:
                        print(f"[WM_FO] ignoring incomplete message ({e!r})")
                silent = time.monotonic() - self.last_heard
                if silent > CENTRAL_TIMEOUT and self.central_up is not False:
                    print(f"[WM_FO] Unable to connect to WM_Central "
                          f"(no news for {silent:.0f} s)")
                    self.central_up = False
        finally:
            self.consumer.close()


# Czeka max `seconds` s na następną wiadomość o prośbie `request_id` z kolejki Inbox.
# Przestaje czekać od razu, gdy Central zamilknie (None; wywołujący sprawdza central_up).
# Podstawa wait_for_verdict() i follow_irrigation().
def next_for_request(inbox: Inbox, request_id: str, seconds: float) -> dict | None:
    """Wait up to `seconds` for the next message about our request `request_id`.
    Gives up at once if Central goes silent."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline and inbox.central_up is not False:
        try:
            msg = inbox.messages.get(timeout=0.5)
        except queue.Empty:
            continue
        if msg.get("request_id") == request_id:  # older requests' leftovers are skipped
            return msg
    return None


# Wypisuje kolejne REQUEST_STATUS od Central (RECEIVED, potem AUTHORIZED albo DENIED
# z powodem). True = zgoda. Brak odpowiedzi przez 10 s albo awaria Central -> False.
def wait_for_verdict(inbox: Inbox, request_id: str) -> bool:
    """Print status updates until AUTHORIZED or DENIED. True if authorized."""
    while msg := next_for_request(inbox, request_id, ANSWER_TIMEOUT):
        if msg["type"] != km.MsgType.REQUEST_STATUS:
            continue
        reason = f" ({msg['reason']})" if msg["reason"] else ""
        print(f"[WM_FO] {request_id}: {msg['status']}{reason}")
        if msg["status"] != km.Status.RECEIVED:
            return msg["status"] == km.Status.AUTHORIZED
    if inbox.central_up is False:
        print(f"[WM_FO] {request_id}: Unable to connect to WM_Central, no verdict")
    else:
        print(f"[WM_FO] {request_id}: no answer from Central after {ANSWER_TIMEOUT:.0f} s")
    return False


# Po zgodzie wypisuje TELEMETRY ze stacji (co 1 s), aż przyjdzie FINISHED
# z podsumowaniem. INTERRUPTED (stacja padła w trakcie) -> czekamy dłużej (RESUME_WAIT)
# na RESUMED: zrestartowany silnik dokończy podlewanie, a telemetria popłynie dalej.
# Cisza (8 s, albo 30 s po INTERRUPTED) kończy śledzenie. Awaria Central też: stacja
# podlewa dalej (PDF). W obu przypadkach spóźniony wynik wypisze potem Inbox.
def follow_irrigation(inbox: Inbox, request_id: str) -> None:
    """Print the station's telemetry for our request until it FINISHES
    (or goes quiet, if the station or Central died)."""
    wait = SILENCE_TIMEOUT  # how long a silence we accept before giving up
    while msg := next_for_request(inbox, request_id, wait):
        if msg["type"] == km.MsgType.TELEMETRY:
            print(
                f"[WM_FO] {msg['ws_id']}: {msg['flow']} L/min, "
                f"{msg['volume']} L ({msg['elapsed']} s)"
            )
        elif msg["type"] == km.MsgType.INTERRUPTED:
            print(f"[WM_FO] {request_id}: {msg['ws_id']} failed while watering, waiting "
                  f"up to {RESUME_WAIT:.0f} s for it to resume")
            wait = RESUME_WAIT
        elif msg["type"] == km.MsgType.RESUMED:
            print(f"[WM_FO] {request_id}: {msg['ws_id']} RESUMED the watering at "
                  f"{msg['elapsed']}/{msg['duration']} s ({msg['volume']} L so far)")
            wait = SILENCE_TIMEOUT
        elif msg["type"] == km.MsgType.FINISHED:
            print(
                f"[WM_FO] {request_id} FINISHED ({msg['reason']}): "
                f"{msg['volume']} L in {msg['duration']} s"
            )
            return
    if inbox.central_up is False:
        print(f"[WM_FO] {request_id}: Unable to connect to WM_Central; the station "
              f"finishes the watering, its result will be shown when it arrives")
    elif wait == RESUME_WAIT:
        print(f"[WM_FO] {request_id}: the station did not resume within "
              f"{RESUME_WAIT:.0f} s; its result will be shown if it does")
    else:
        print(f"[WM_FO] {request_id}: no news from the station for {SILENCE_TIMEOUT:.0f} s")


# Jedno podlewanie od początku do końca: nowe request_id -> follow (Inbox ma przekazywać
# wiadomości o nim) -> publish IRRIGATION_REQUEST (z regionem operatora) ->
# wait_for_verdict -> (jeśli zgoda) follow_irrigation -> unfollow. Pole "ip" (my_ip)
# trafia do logu audytowego Central (Release 2: skąd przyszła prośba). Gdy Central nie
# działa, prośby w ogóle nie wysyła (PDF: nowych próśb nie da się wtedy przyjąć).
# Wołana z run_file i run_interactive.
def run_request(producer: Producer, inbox: Inbox, operator_id: str, region: str,
                ws_id: str, duration: int) -> None:
    """One irrigation from start to end: request, verdict, telemetry, summary."""
    if inbox.central_up is False:
        print("[WM_FO] Unable to connect to WM_Central: request not sent")
        return
    request_id = km.new_request_id()
    inbox.follow(request_id)  # before publishing, so not even the first answer is missed
    try:
        km.publish(producer, km.FO_REQUESTS, region, operator_id,
                   km.MsgType.IRRIGATION_REQUEST, request_id=request_id,
                   operator_id=operator_id, ws_id=ws_id, duration=duration, region=region,
                   ip=my_ip())
        print(f"[WM_FO] request {request_id} sent: {ws_id} for {duration} s")
        if wait_for_verdict(inbox, request_id):
            follow_irrigation(inbox, request_id)
    finally:
        inbox.unfollow(request_id)


# Po restarcie FO: dzięki trwałej grupie konsumenta Kafka najpierw oddaje zaległe
# wiadomości. Wypisuje wyniki naszych podlewań zakończonych w międzyczasie i zwraca te,
# które jeszcze trwają (run() śledzi je dalej przez Inbox). Wołana raz, na starcie,
# ZANIM ruszy wątek Inbox – wtedy konsumenta nie używa nikt inny.
def catch_up(consumer: Consumer, operator_id: str) -> dict[str, str]:
    """After a restart Kafka first hands us everything we missed (our group remembers
    where we stopped reading). Show the results of our irrigations that finished
    meanwhile; return the ones still running (request_id -> ws_id)."""
    running = {}  # request_id -> ws_id: ours, started, not FINISHED yet
    deadline = time.monotonic() + CATCH_UP_MAX
    # the backlog is read in a burst; a quiet poll means we've reached "now". 1.5 s is
    # longer than the 1 s telemetry interval, so a watering of ours still running shows up
    while time.monotonic() < deadline and (msg := km.poll(consumer, 1.5)) is not None:
        if msg.get("operator_id") != operator_id:
            continue
        rid = msg["request_id"]
        if (msg["type"] in (km.MsgType.TELEMETRY, km.MsgType.RESUMED)
                or msg.get("status") == km.Status.AUTHORIZED):
            running[rid] = msg["ws_id"]
        elif msg["type"] == km.MsgType.INTERRUPTED:
            print(f"[WM_FO] while you were away: {rid} at {msg['ws_id']} was INTERRUPTED "
                  f"(the station failed)")
        elif msg["type"] == km.MsgType.FINISHED:
            running.pop(rid, None)
            print(f"[WM_FO] while you were away: {rid} at {msg['ws_id']} FINISHED "
                  f"({msg['reason']}): {msg['volume']} L in {msg['duration']} s")
    return running


# Wypisuje najnowszą listę STATIONS z Inbox (Central rozsyła ją co 2 s) i oznacza
# stacje dostępne w regionie operatora (tylko o nie może prosić). Zaraz po starcie
# listy może jeszcze nie być – wtedy czeka na nią max 3 s. Gdy Central nie działa,
# stara lista byłaby nieaktualna, więc jej nie pokazuje.
def show_stations(inbox: Inbox, region: str) -> None:
    """Print the newest station list Central has broadcast."""
    deadline = time.monotonic() + STATIONS_WAIT
    while inbox.stations is None and time.monotonic() < deadline:
        time.sleep(0.2)
    stations = inbox.stations
    if stations is None or inbox.central_up is False:
        print("[WM_FO] Unable to connect to WM_Central: no station list")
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
def run_file(path: str, producer: Producer, inbox: Inbox, operator_id: str,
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
        run_request(producer, inbox, operator_id, region, ws_id, duration)
        if i < len(lines):
            print(f"[WM_FO] waiting {FILE_PAUSE:.0f} s before the next request")
            time.sleep(FILE_PAUSE)
    print("[WM_FO] all requests from the file done")


# Czyta jedną linię z klawiatury; zamknięte wejście (Ctrl+D, brak terminala) = "".
def read_line() -> str:
    print("[WM_FO] menu: <ws_id> <seconds> = request irrigation (e.g. WS2 30), "
          "list = stations of my region, empty line = quit")
    try:
        return input("[WM_FO] > ").strip()
    except EOFError:
        return ""


# Tryb interaktywny: "WS2 30" = prośba, "list" = lista stacji, pusta linia = koniec.
def run_interactive(producer: Producer, inbox: Inbox, operator_id: str,
                    region: str) -> None:
    while line := read_line():
        if line == "list":
            show_stations(inbox, region)
            continue
        try:
            ws_id, duration = parse_request(line)
        except ValueError:
            print("[WM_FO] expected: <ws_id> <seconds>, or list")
            continue
        run_request(producer, inbox, operator_id, region, ws_id, duration)


# Start FO: argumenty (broker, ID operatora, region, opcjonalny plik), producent, TRWAŁY
# konsument "fo-<ID>" na partycji regionu w wm.fo.notifications, catch_up, potem wątek
# Inbox przejmuje konsumenta; dalsze śledzenie trwających podlewań, lista stacji i tryb
# plikowy albo interaktywny. Na końcu każe wątkowi Inbox skończyć (on zamyka konsumenta).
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
    running = catch_up(consumer, args.operator_id)

    inbox = Inbox(consumer, args.operator_id)  # from now on only its thread uses the consumer
    inbox_thread = threading.Thread(target=inbox.run, daemon=True)
    inbox_thread.start()
    try:
        for rid, ws_id in running.items():
            print(f"[WM_FO] {rid} at {ws_id} is still watering, following it")
            inbox.follow(rid)
            try:
                follow_irrigation(inbox, rid)
            finally:
                inbox.unfollow(rid)
        show_stations(inbox, args.region)
        if args.file:
            run_file(args.file, producer, inbox, args.operator_id, args.region)
        else:
            run_interactive(producer, inbox, args.operator_id, args.region)
    finally:
        inbox.stop.set()  # never close the consumer here: the Inbox thread may be in poll()
        inbox_thread.join(timeout=3)


# Funkcja uruchamiana komendą WM_FO; Ctrl+C kończy program bez śladu stosu (traceback).
def main() -> None:
    try:
        run()
    except KeyboardInterrupt:
        print("[WM_FO] stopped (Ctrl+C)")
