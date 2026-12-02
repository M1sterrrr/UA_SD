# Silnik stacji (WM_WS_E) – symuluje zawór i przepływomierz. Dwa kanały: gniazdo do
# swojego monitora (odpowiada na IDENTIFY i HEALTH) oraz Kafka (czyta komendy
# START/STOP/BLOCK/ACTIVATE z partycji swojego regionu w wm.ws.commands, wysyła
# TELEMETRY co 1 s i FINISHED do wm.ws.events). Menu z klawiatury: w (poproś
# o podlewanie), s (stop), f (awaria).
import argparse
import random
import socket
import threading
import time

from confluent_kafka import Consumer, KafkaException, Producer

from wm_common import kafka_msgs as km
from wm_common.cli import host_port
from wm_common.messages import CENTRAL_DOWN, Message, OpCode, recv, send


# Wspólny stan wątków silnika. threading.Event to bezpieczna wątkowo flaga
# (set/clear/is_set/wait): fault = awaria z menu "f", stop_watering = przerwij podlewanie,
# out_of_service = zablokowany przez Central (BLOCK, aż do ACTIVATE), listening = wątek
# Kafki czyta już partycję naszego regionu, supervised = monitor jest podłączony.
# ws_id, lokalizację i region ustawia monitor wiadomością IDENTIFY, a central_up
# (czy monitor ma połączenie z Central) – każdą wiadomością HEALTH.
class EngineState:
    """Everything the engine's threads share."""

    def __init__(self) -> None:
        self.ws_id: str | None = None  # set once by the monitor (IDENTIFY)
        self.location: str | None = None
        self.region: str | None = None  # the station's region (F2b: our Kafka partition)
        self.fault = threading.Event()  # menu "f": simulated fault (answer KO)
        self.stop_watering = threading.Event()  # menu "s": end the irrigation now
        self.out_of_service = threading.Event()  # Central's BLOCK (until ACTIVATE)
        self.listening = threading.Event()  # our region's Kafka partition is assigned
        self.supervised = threading.Event()  # a monitor is connected and has identified us
        self.central_up: bool | None = None  # per the monitor; None = unknown (no monitor)


RETRY_DELAY = 3.0  # seconds between attempts to reach the monitor
LISTEN_TIMEOUT = 2.0  # max wait for Kafka before answering IDENTIFY (monitor waits 3 s)

MENU = ("[WM_WS_E] menu: w <operator_id> <seconds> = water (e.g. w OP1 30), "
        "s = stop watering, f = toggle simulated fault")


# Menu "w OP1 30": silnik prosi Central o podlewanie jak FO (IRRIGATION_REQUEST, ale
# w wm.ws.events, z regionem stacji – operator musi być z tego regionu). Werdykt
# (REQUEST_STATUS) przyjdzie w wm.ws.commands; jeśli zgoda, przyjdzie też zwykły START.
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
    request_id = km.new_request_id()
    km.publish(producer, km.WS_EVENTS, me.region, me.ws_id, km.MsgType.IRRIGATION_REQUEST,
               request_id=request_id, operator_id=operator_id,
               ws_id=me.ws_id, duration=duration, region=me.region)
    print(f"[WM_WS_E] request {request_id} sent to Central: {duration} s for {operator_id}")


# Wątek menu klawiatury: w = request_watering, f = włącz/wyłącz awarię (włączenie
# przerywa też podlewanie, a monitor zobaczy KO przy następnym HEALTH), s = stop.
def keyboard_loop(me: EngineState, producer: Producer) -> None:
    """Runs in its own thread: the station's local menu."""
    print(MENU)
    while True:
        try:
            words = input().split()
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
        else:
            print(MENU)


# Wątek jednego podlewania (startuje go handle_command po START): co sekundę losuje
# przepływ 18–22 L/min, sumuje objętość i publikuje TELEMETRY. Kończy się po czasie,
# po stopie, awarii albo blokadzie i publikuje FINISHED z powodem
# (TIME_LIMIT/STOPPED/LEAK/BLOCKED). Czytają to Central (handle_*) i FO.
def water(producer: Producer, msg: dict, me: EngineState) -> None:
    """Runs in its own thread: simulate the flow meter, sending a TELEMETRY
    reading every second, until the time limit, a stop, a fault or a block."""
    ws_id, rid, duration = msg["ws_id"], msg["request_id"], msg["duration"]
    op = msg["operator_id"]  # in every event, so a restarted FO can recognise its own
    region = me.region  # START only reaches us after IDENTIFY, so it is known
    assert region is not None
    print(f"[WM_WS_E] VALVE OPEN: request {rid} by {op}, {duration} s")
    me.stop_watering.clear()  # forget an "s" pressed while we weren't watering
    volume, elapsed = 0.0, 0

    # never water with a fault or while Central has us out of service
    while elapsed < duration and not me.fault.is_set() and not me.out_of_service.is_set():
        # wait() sleeps 1 s like time.sleep(1), but returns True at once if it is set
        if me.stop_watering.wait(1):
            break
        elapsed += 1
        flow = round(random.uniform(18, 22), 1)  # L/min, a slightly noisy sensor
        volume += flow / 60  # litres that flowed during this one second
        km.publish(producer, km.WS_EVENTS, region, ws_id, km.MsgType.TELEMETRY,
                   ws_id=ws_id, request_id=rid, operator_id=op, flow=flow,
                   volume=round(volume, 2), elapsed=elapsed)
        print(f"[WM_WS_E] {flow} L/min, {volume:.2f} L ({elapsed}/{duration} s)")

    if me.fault.is_set():
        reason = km.EndReason.LEAK
    elif me.out_of_service.is_set():
        reason = km.EndReason.BLOCKED
    elif elapsed < duration:
        reason = km.EndReason.STOPPED
    else:
        reason = km.EndReason.TIME_LIMIT
    km.publish(producer, km.WS_EVENTS, region, ws_id, km.MsgType.FINISHED,
               ws_id=ws_id, request_id=rid, operator_id=op, volume=round(volume, 2),
               duration=elapsed, reason=reason)
    print(f"[WM_WS_E] VALVE CLOSED ({reason}): {volume:.2f} L in {elapsed} s")
    if me.central_up is False:  # PDF: finish the watering, then stop until Central is back
        print("[WM_WS_E] Unable to connect to WM_Central: no new irrigations until it is back")


# Reakcja na jedną wiadomość Kafki dla naszej stacji: START -> nowy wątek water(),
# STOP -> stop_watering, BLOCK -> out_of_service + stop, ACTIVATE -> koniec blokady,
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
def command_loop(consumer: Consumer, producer: Producer, me: EngineState,
                 stop: threading.Event) -> None:
    """Runs in its own thread: read commands and request answers, keep only ours.
    This thread owns the consumer, so it is also the one that closes it."""
    assigned = None  # the region whose partition we read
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
            msg = km.poll(consumer, 0.5)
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


# Rozmowa z monitorem: IDENTIFY -> zapamiętuje ws_id, lokalizację i region, czeka
# (max 2 s), aż wątek Kafki zacznie czytać partycję regionu, i odpowiada OK – dzięki
# temu monitor zgłosi nas jako zdrowych dopiero, gdy START na pewno do nas dotrze;
# HEALTH#<UP|DOWN> -> update_central, potem OK albo KO (gdy jest awaria); KO od monitora = odmowa (inny silnik jest już
# podłączony) -> ConnectionError i ponowna próba za 3 s. Działa, aż monitor się rozłączy.
def monitor_loop(sock: socket.socket, me: EngineState) -> None:
    """Answer the monitor's IDENTIFY and HEALTH requests until it disconnects."""
    while True:
        msg = recv(sock)
        if msg.op == OpCode.IDENTIFY:
            ws_id, location, region = msg.fields
            if region != me.region:
                me.listening.clear()  # a new region: the Kafka thread must switch partition
            me.ws_id, me.location, me.region = ws_id, location, region
            print(f"[WM_WS_E] I am station {me.ws_id} ({me.location}, region {me.region})")
            me.supervised.set()
            if not me.listening.wait(LISTEN_TIMEOUT):
                print("[WM_WS_E] not listening on Kafka yet, Central's commands may be missed")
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
                monitor_loop(sock, me)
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
