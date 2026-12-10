# Silnik stacji (WM_WS_E) – symuluje zawór i przepływomierz. Dwa kanały: gniazdo do
# swojego monitora (odpowiada na IDENTIFY i HEALTH) oraz Kafka (czyta komendy
# START/STOP/BLOCK/ACTIVATE z partycji swojego regionu w wm.ws.commands, wysyła
# TELEMETRY co 1 s i FINISHED do wm.ws.events). Menu z klawiatury: w (poproś
# o podlewanie), s (stop), f (awaria). Trwające podlewanie zapisuje co sekundę do pliku,
# więc po awarii i ponownym uruchomieniu silnik je wznawia.
import argparse
import json
import os
import random
import socket
import threading
import time

from confluent_kafka import Consumer, KafkaException, Producer

from wm_common import kafka_msgs as km
from wm_common.cli import host_port, my_ip
from wm_common.crypto import fingerprint, new_key
from wm_common.messages import CENTRAL_DOWN, Message, OpCode, recv, send


# Wspólny stan wątków silnika. threading.Event to bezpieczna wątkowo flaga
# (set/clear/is_set/wait): fault = awaria z menu "f", stop_watering = przerwij podlewanie,
# out_of_service = zablokowany przez Central (BLOCK, aż do ACTIVATE), listening = wątek
# Kafki czyta już partycję naszego regionu, supervised = monitor jest podłączony.
# ws_id, lokalizację, region i klucz stacji ustawia monitor wiadomością IDENTIFY, a central_up
# (czy monitor ma połączenie z Central) – każdą wiadomością HEALTH.
class EngineState:
    """Everything the engine's threads share."""

    def __init__(self) -> None:
        self.ws_id: str | None = None  # set once by the monitor (IDENTIFY)
        self.location: str | None = None
        self.region: str | None = None  # the station's region (F2b: our Kafka partition)
        self.key: str | None = None  # Release 2: symmetric key from Central (memory only)
        self.wrong_key: str | None = None  # menu "k": a key Central doesn't know (simulation)
        self.fault = threading.Event()  # menu "f": simulated fault (answer KO)
        self.stop_watering = threading.Event()  # menu "s": end the irrigation now
        self.out_of_service = threading.Event()  # Central's BLOCK (until ACTIVATE)
        self.listening = threading.Event()  # our region's Kafka partition is assigned
        self.watering = threading.Event()  # a water() thread is running
        self.supervised = threading.Event()  # a monitor is connected and has identified us
        self.central_up: bool | None = None  # per the monitor; None = unknown (no monitor)

    # Klucz, którym silnik NAPRAWDĘ szyfruje i odszyfrowuje Kafkę: zwykle ten od Central,
    # a po "k" – zepsuty (symulacja zmiany klucza tylko po stronie stacji).
    def secret(self) -> str | None:
        return self.wrong_key or self.key


RETRY_DELAY = 3.0  # seconds between attempts to reach the monitor
# where the running irrigation is saved (each station has its own file there)
STATE_DIR = os.environ.get("WM_STATE_DIR", ".")
LISTEN_TIMEOUT = 2.0  # max wait for Kafka before answering IDENTIFY (monitor waits 3 s)

MENU = ("[WM_WS_E] menu: w <operator_id> <seconds> = water (e.g. w OP1 30), "
        "s = stop watering, f = toggle simulated fault, k = toggle wrong encryption key")


# Menu "w OP1 30": silnik prosi Central o podlewanie jak FO (IRRIGATION_REQUEST, ale
# w wm.ws.events, z regionem stacji – operator musi być z tego regionu). Werdykt
# (REQUEST_STATUS) przyjdzie w wm.ws.commands; jeśli zgoda, przyjdzie też zwykły START.
# Pole "ip" (my_ip) trafia do logu audytowego Central.
def request_watering(producer: Producer, me: EngineState, words: list[str]) -> None:
    """Menu "w OP1 30": ask Central for an irrigation, exactly like the FO app does.
    Central checks it and, if authorized, sends us a normal START."""
    try:
        _, operator_id, seconds = words
        duration = int(seconds)
    except ValueError:
        print("[WM_WS_E] usage: w <operator_id> <seconds>")
        return
    if not me.supervised.is_set():  # PDF: without a monitor the WS is faulty
        print("[WM_WS_E] FAULTY: no monitor connected, no irrigations possible")
        return
    if me.central_up is False:  # PDF: no new requests while Central is down
        print("[WM_WS_E] Unable to connect to WM_Central: request not sent")
        return
    if me.ws_id is None or me.region is None:
        print("[WM_WS_E] not identified by the monitor yet, try again in a moment")
        return
    if me.key is None:  # revoked by Central: nothing we send could be read
        print("[WM_WS_E] no key (revoked by Central): the monitor must authenticate again (a)")
        return
    request_id = km.new_request_id()
    km.publish(producer, km.WS_EVENTS, me.region, me.ws_id, km.MsgType.IRRIGATION_REQUEST,
               secret=me.secret(), request_id=request_id, operator_id=operator_id,
               ws_id=me.ws_id, duration=duration, region=me.region, ip=my_ip())
    print(f"[WM_WS_E] request {request_id} sent to Central: {duration} s for {operator_id}")


# Menu "k": przełącza silnik między kluczem od Central a losowym, którego Central nie zna
# (symulacja incydentu "klucz zmieniony po jednej stronie"). Od razu wysyła KEY_CHECK nowym
# kluczem, żeby Central od razu wiedział: zły klucz -> błąd "Unintelligible messages",
# poprawny -> błąd znika. W trakcie podlewania odmawia: Central nie odczytałby FINISHED
# i stacja zostałaby u niego na zawsze WATERING.
def toggle_wrong_key(producer: Producer, me: EngineState) -> None:
    if me.ws_id is None or me.region is None or me.key is None:
        print("[WM_WS_E] no key yet: wait until the monitor identifies us")
        return
    if me.watering.is_set():
        print("[WM_WS_E] watering: stop it first (s), otherwise Central could not read FINISHED")
        return
    me.wrong_key = None if me.wrong_key else new_key()
    if me.wrong_key:
        print(f"[WM_WS_E] using a WRONG key {fingerprint(me.wrong_key)} "
              f"(Central's is {fingerprint(me.key)})")
    else:
        print(f"[WM_WS_E] back to Central's key {fingerprint(me.key)}")
    km.publish(producer, km.WS_EVENTS, me.region, me.ws_id, km.MsgType.KEY_CHECK,
               secret=me.secret(), ws_id=me.ws_id)


# Wątek menu klawiatury: w = request_watering, f = włącz/wyłącz awarię (włączenie
# przerywa też podlewanie, a monitor zobaczy KO przy następnym HEALTH), s = stop,
# k = toggle_wrong_key.
def keyboard_loop(me: EngineState, producer: Producer) -> None:
    """Runs in its own thread: the station's local menu."""
    while True:
        print(MENU)  # before every command: the options are always in sight
        try:
            words = input("[WM_WS_E] > ").split()
        except EOFError:  # stdin closed (Ctrl+D): no more keyboard input
            return
        choice = words[0].lower() if words else ""
        if choice == "w":
            request_watering(producer, me, words)
        elif choice == "f":
            if me.fault.is_set():
                me.fault.clear()
                print("[WM_WS_E] fault cleared, answering OK")
            else:
                me.fault.set()
                me.stop_watering.set()  # a fault must end any irrigation immediately
                print("[WM_WS_E] fault simulated, answering KO")
        elif choice == "s":
            me.stop_watering.set()  # the watering thread notices within a second
        elif choice == "k":
            toggle_wrong_key(producer, me)
        elif choice:
            print(f"[WM_WS_E] unknown command: {choice}")


# Plik z trwającym podlewaniem tej stacji, np. ./wm_ws_e_WS2.json.
def state_path(ws_id: str) -> str:
    return os.path.join(STATE_DIR, f"wm_ws_e_{ws_id}.json")


# Zapisuje stan podlewania. Najpierw do pliku tymczasowego, potem os.replace() podmienia
# go w jednym, atomowym kroku – awaria w połowie zapisu nie zostawi uszkodzonego pliku.
def save_watering(saved: dict) -> None:
    path = state_path(saved["ws_id"])
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(saved, f)
    os.replace(path + ".tmp", path)


# Zapisany stan albo None (brak pliku = nie było przerwanego podlewania).
def load_watering(ws_id: str) -> dict | None:
    try:
        with open(state_path(ws_id), encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as e:  # unreadable: better not to water blindly
        print(f"[WM_WS_E] ignoring a broken saved irrigation ({e})")
        return None


# Usuwa plik po zakończonym podlewaniu (FINISHED już wysłany).
def forget_watering(ws_id: str) -> None:
    try:
        os.remove(state_path(ws_id))
    except FileNotFoundError:
        pass


# Wątek jednego podlewania (startuje go handle_command po START): co sekundę losuje
# przepływ 18–22 L/min, sumuje objętość i publikuje TELEMETRY. Kończy się po czasie,
# po stopie, awarii albo blokadzie i publikuje FINISHED z powodem
# (TIME_LIMIT/STOPPED/LEAK/BLOCKED). Czytają to Central (handle_*) i FO.
# Po każdej sekundzie zapisuje stan do pliku (save_watering); po FINISHED plik usuwa.
# Przy wznowieniu (resume_watering) zaczyna od zapisanych `elapsed` i `volume`.
def water(producer: Producer, msg: dict, me: EngineState,
          elapsed: int = 0, volume: float = 0.0) -> None:
    """Runs in its own thread: simulate the flow meter, sending a TELEMETRY
    reading every second, until the time limit, a stop, a fault or a block."""
    ws_id, rid, duration = msg["ws_id"], msg["request_id"], msg["duration"]
    op = msg["operator_id"]  # in every event, so a restarted FO can recognise its own
    region = me.region  # START only reaches us after IDENTIFY, so it is known
    assert region is not None
    me.watering.set()
    resumed = f", resumed at {elapsed} s" if elapsed else ""
    print(f"[WM_WS_E] VALVE OPEN: request {rid} by {op}, {duration} s{resumed}")
    me.stop_watering.clear()  # forget an "s" pressed while we weren't watering
    saved = {"ws_id": ws_id, "request_id": rid, "operator_id": op, "duration": duration}
    save_watering(saved | {"elapsed": elapsed, "volume": volume})

    # never water with a fault or while Central has us out of service
    while elapsed < duration and not me.fault.is_set() and not me.out_of_service.is_set():
        # wait() sleeps 1 s like time.sleep(1), but returns True at once if it is set
        if me.stop_watering.wait(1) or me.secret() is None:  # stopped, or keys revoked
            break
        elapsed += 1
        flow = round(random.uniform(18, 22), 1)  # L/min, a slightly noisy sensor
        volume += flow / 60  # litres that flowed during this one second
        km.publish(producer, km.WS_EVENTS, region, ws_id, km.MsgType.TELEMETRY,
                   secret=me.secret(), ws_id=ws_id, request_id=rid, operator_id=op, flow=flow,
                   volume=round(volume, 2), elapsed=elapsed)
        print(f"[WM_WS_E] {flow} L/min, {volume:.2f} L ({elapsed}/{duration} s)")
        save_watering(saved | {"elapsed": elapsed, "volume": round(volume, 2)})

    if me.secret() is None:  # REVOKED: Central has already ended this irrigation itself
        forget_watering(ws_id)
        me.watering.clear()
        print(f"[WM_WS_E] VALVE CLOSED (keys revoked): {volume:.2f} L in {elapsed} s, "
              "no FINISHED (no key; Central closed the irrigation itself)")
        return
    if me.fault.is_set():
        reason = km.EndReason.LEAK
    elif me.out_of_service.is_set():
        reason = km.EndReason.BLOCKED
    elif elapsed < duration:
        reason = km.EndReason.STOPPED
    else:
        reason = km.EndReason.TIME_LIMIT
    km.publish(producer, km.WS_EVENTS, region, ws_id, km.MsgType.FINISHED,
               secret=me.secret(), ws_id=ws_id, request_id=rid, operator_id=op, volume=round(volume, 2),
               duration=elapsed, reason=reason)
    forget_watering(ws_id)  # only now: a crash before this line resends FINISHED
    me.watering.clear()
    print(f"[WM_WS_E] VALVE CLOSED ({reason}): {volume:.2f} L in {elapsed} s")
    if me.central_up is False:  # PDF: finish the watering, then stop until Central is back
        print("[WM_WS_E] Unable to connect to WM_Central: no new irrigations until it is back")


# Wołana po IDENTIFY (dopiero wtedy znamy ws_id): jeśli jest plik z podlewaniem
# przerwanym awarią silnika, wysyła RESUMED do Central i podlewa dalej przez pozostały
# czas (wymóg: stacja nie gubi tego, co już podlała, i na końcu wysyła wynik).
def resume_watering(producer: Producer, me: EngineState) -> None:
    """Continue an irrigation that was running when the engine went down."""
    if me.watering.is_set() or me.ws_id is None or me.region is None:
        return  # already watering (the monitor reconnected), or not identified yet
    saved = load_watering(me.ws_id)
    if saved is None:
        return
    elapsed, volume = saved["elapsed"], saved["volume"]
    print(f"[WM_WS_E] unfinished irrigation {saved['request_id']} found "
          f"({elapsed}/{saved['duration']} s, {volume} L): resuming it")
    km.publish(producer, km.WS_EVENTS, me.region, me.ws_id, km.MsgType.RESUMED,
               secret=me.secret(), ws_id=me.ws_id, request_id=saved["request_id"],
               operator_id=saved["operator_id"], duration=saved["duration"],
               elapsed=elapsed, volume=volume)
    me.watering.set()  # at once, so a quick second IDENTIFY can't resume it twice
    threading.Thread(target=water, args=(producer, saved, me, elapsed, volume),
                     daemon=True).start()


# Reakcja na jedną wiadomość Kafki dla naszej stacji: START -> nowy wątek water(),
# STOP -> stop_watering, BLOCK -> out_of_service + stop, ACTIVATE -> koniec blokady,
# REVOKED -> zapominamy klucz i zamykamy zawór (nowy klucz przyjdzie w IDENTIFY od monitora),
# WEATHER_ALERT / WEATHER_OK -> tylko komunikat (to Central nie autoryzuje nowych podlewań;
# trwające kończy się normalnie),
# REQUEST_STATUS -> wypisuje werdykt Central dla prośby z naszego menu "w".
def handle_command(msg: dict, producer: Producer, me: EngineState) -> None:
    if msg["type"] == km.MsgType.START:
        # water in a separate thread, so we keep reading commands meanwhile
        threading.Thread(target=water, args=(producer, msg, me), daemon=True).start()
    elif msg["type"] == km.MsgType.STOP:
        print(f"[WM_WS_E] STOP from Central ({msg.get('reason', '')})")
        me.stop_watering.set()
    elif msg["type"] == km.MsgType.BLOCK:
        me.out_of_service.set()
        me.stop_watering.set()  # end any irrigation in progress
        print("[WM_WS_E] *** OUT OF SERVICE *** (blocked by Central)")
    elif msg["type"] == km.MsgType.ACTIVATE:
        me.out_of_service.clear()
        print("[WM_WS_E] activated by Central: back in service")
    elif msg["type"] == km.MsgType.REVOKED:  # Release 2: the admin revoked our key
        me.stop_watering.set()  # close the valve: we can't report anything without a key
        me.key = me.wrong_key = None
        print("[WM_WS_E] *** KEYS REVOKED by Central *** OUT OF SERVICE until the monitor "
              "authenticates again (menu 'a' there)")
    elif msg["type"] == km.MsgType.WEATHER_ALERT:  # Release 2: from WM_W through Central
        print(f"[WM_WS_E] *** WEATHER ALERT *** ({msg.get('weather')}): no new irrigations; "
              f"{'the current one will finish' if me.watering.is_set() else 'out of service'}")
    elif msg["type"] == km.MsgType.WEATHER_OK:
        print("[WM_WS_E] weather alert over: back in service")
    elif msg["type"] == km.MsgType.REQUEST_STATUS:  # Central's answer to our menu "w"
        reason = f" ({msg['reason']})" if msg["reason"] else ""
        print(f"[WM_WS_E] request {msg['request_id']} by {msg['operator_id']}: "
              f"{msg['status']}{reason}")
    else:
        print(f"[WM_WS_E] command {msg['type']} not implemented yet")


# Wątek Kafki – JEDYNY, który dotyka konsumenta. Gdy monitor poda region (IDENTIFY),
# przypisuje sobie partycję tego regionu w wm.ws.commands (assign_region) i ustawia
# `listening`. Potem czyta komendy, zostawia tylko te z naszym ws_id (partycja ma
# cały region) i przekazuje je do handle_command. Kończy się, gdy run() ustawi `stop`.
# Release 2: komendy są zaszyfrowane kluczem stacji. Wiadomość innej stacji (klucz Kafki
# != nasze ws_id) pomijamy, zanim spróbujemy ją odszyfrować (our_key zwraca None);
# naszej, której nie da się odszyfrować -> "Unintelligible messages with WM_Central."
def command_loop(consumer: Consumer, producer: Producer, me: EngineState,
                 stop: threading.Event) -> None:
    """Runs in its own thread: read commands and request answers, keep only ours.
    This thread owns the consumer, so it is also the one that closes it."""
    assigned = None  # the region whose partition we read

    def our_key(ws_id: str) -> str | None:  # only our own station's messages
        return me.secret() if ws_id == me.ws_id else None

    try:
        while not stop.is_set():
            if me.region is not None and me.region != assigned:
                try:
                    km.assign_region(consumer, [km.WS_COMMANDS], me.region)
                except KafkaException as e:
                    print(f"[WM_WS_E] Kafka not reachable ({e}), retrying in {RETRY_DELAY:.0f} s")
                    time.sleep(RETRY_DELAY)
                    continue
                assigned = me.region
                me.listening.set()
                print(f"[WM_WS_E] listening on {km.WS_COMMANDS}, partition of {assigned}")
            try:
                msg = km.poll(consumer, 0.5, our_key)
            except km.UnintelligibleMessage:
                print("[WM_WS_E] Unintelligible messages with WM_Central "
                      "(a command can't be decrypted with our key)")
                continue
            if msg is None or me.ws_id is None or msg.get("ws_id") != me.ws_id:
                continue  # nothing, not identified yet, or another station's command
            try:
                handle_command(msg, producer, me)
            except KeyError as e:
                print(f"[WM_WS_E] ignoring incomplete command ({e!r})")
    finally:
        consumer.close()


# Wołana przy każdym HEALTH: zapamiętuje, czy monitor ma połączenie z Central,
# i wypisuje komunikat tylko przy ZMIANIE (HEALTH przychodzi co sekundę).
# Trwającego podlewania nie przerywa – tak każe PDF: stacja kończy, co zaczęła.
def update_central(me: EngineState, up: bool) -> None:
    """Remember whether Central is reachable; print only when that changes."""
    if up == me.central_up:
        return
    if not up:
        print("[WM_WS_E] Unable to connect to WM_Central: a running irrigation will "
              "finish, no new ones until Central is back")
    elif me.central_up is False:
        print("[WM_WS_E] WM_Central reachable again: irrigations possible")
    me.central_up = up


# Rozmowa z monitorem: IDENTIFY -> zapamiętuje ws_id, lokalizację, region i klucz, czeka
# (max 2 s), aż wątek Kafki zacznie czytać partycję regionu, wznawia przerwane
# podlewanie (resume_watering) i odpowiada OK – dzięki
# temu monitor zgłosi nas jako zdrowych dopiero, gdy START na pewno do nas dotrze;
# HEALTH#<UP|DOWN> -> update_central, potem OK albo KO (gdy jest awaria); KO od monitora = odmowa (inny silnik jest już
# podłączony) -> ConnectionError i ponowna próba za 3 s. Działa, aż monitor się rozłączy.
def monitor_loop(sock: socket.socket, me: EngineState, producer: Producer) -> None:
    """Answer the monitor's IDENTIFY and HEALTH requests until it disconnects."""
    while True:
        msg = recv(sock)
        if msg.op == OpCode.IDENTIFY:
            ws_id, location, region, key = msg.fields
            if region != me.region:
                me.listening.clear()  # a new region: the Kafka thread must switch partition
            me.ws_id, me.location, me.region, me.key = ws_id, location, region, key
            print(f"[WM_WS_E] I am station {me.ws_id} ({me.location}, region {me.region}), "
                  f"key from WM_Central {fingerprint(key)}")
            me.supervised.set()
            if not me.listening.wait(LISTEN_TIMEOUT):
                print("[WM_WS_E] not listening on Kafka yet, Central's commands may be missed")
            resume_watering(producer, me)  # before OK: Central hears RESUMED first
            send(sock, Message(OpCode.OK))
        elif msg.op == OpCode.HEALTH:
            update_central(me, msg.fields != [CENTRAL_DOWN])
            send(sock, Message(OpCode.KO if me.fault.is_set() else OpCode.OK))
        elif msg.op == OpCode.KO:  # the monitor refuses us (another engine is connected)
            raise ConnectionError(f"monitor refused us: {', '.join(msg.fields)}")
        else:
            send(sock, Message(OpCode.KO, ["unknown request"]))


# Start silnika: argumenty (broker, adres monitora), producent, wątek klawiatury,
# konsument Kafki (bez partycji – tę wybierze po IDENTIFY) i jego wątek, potem w pętli
# łączenie z monitorem. Po utracie monitora zamyka zawór (stop_watering) i co 3 s
# próbuje połączyć się ponownie.
def run() -> None:
    parser = argparse.ArgumentParser(prog="WM_WS_E")
    parser.add_argument("broker", type=host_port, help="Kafka bootstrap server HOST:PORT")
    parser.add_argument("monitor", type=host_port, help="WM_WS_M HOST:PORT")
    args = parser.parse_args()

    me = EngineState()
    producer = km.make_producer(args.broker)
    threading.Thread(target=keyboard_loop, args=(me, producer), daemon=True).start()

    # The consumer reads nothing yet: our region (= partition) comes with IDENTIFY
    stop = threading.Event()  # tells the Kafka thread to finish
    consumer = km.new_consumer(args.broker, "engine")
    kafka_thread = threading.Thread(
        target=command_loop, args=(consumer, producer, me, stop), daemon=True
    )
    kafka_thread.start()

    try:
        while True:  # reconnect forever: the monitor may restart
            try:
                sock = socket.create_connection(args.monitor)
            except OSError as e:
                print(f"[WM_WS_E] monitor not reachable ({e}), retrying in {RETRY_DELAY:.0f} s")
                time.sleep(RETRY_DELAY)
                continue
            print(f"[WM_WS_E] connected to monitor at {args.monitor}")
            try:
                monitor_loop(sock, me, producer)
            except ConnectionError as e:
                print(f"[WM_WS_E] lost the monitor ({e}), reconnecting")
                print("[WM_WS_E] FAULTY: no irrigations until a monitor is back")
                me.stop_watering.set()  # nobody supervises us now: close the valve
            finally:
                sock.close()
                me.supervised.clear()
                me.central_up = None  # we can only know it through a monitor
    finally:
        stop.set()  # never close the consumer here: the Kafka thread may be inside poll()
        kafka_thread.join(timeout=3)


# Funkcja uruchamiana komendą WM_WS_E; Ctrl+C kończy program z komunikatem.
def main() -> None:
    try:
        run()
    except KeyboardInterrupt:
        print("[WM_WS_E] stopped (Ctrl+C)")
