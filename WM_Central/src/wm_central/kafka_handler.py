# Strona Kafki w Central. Wątek consume() czyta wm.fo.requests (prośby od FO i admina)
# oraz wm.ws.events (TELEMETRY, FINISHED i prośby z menu silników). Na prośby odpowiada
# REQUEST_STATUS tam, skąd przyszły (FO -> wm.fo.notifications, silnik -> wm.ws.commands),
# wysyła START do silnika w wm.ws.commands, a TELEMETRY i FINISHED przekazuje operatorowi
# (FO nie czyta tematów stacji). Drugi wątek, broadcast_stations(), co 2 s rozsyła listę
# stacji. Każda wiadomość idzie do partycji swojego regionu. Release 2: consume() czyta też
# wm.central.weather (alerty pogodowe od WM_W przez API_Central). Grupa konsumenta jest trwała:
# po restarcie Central najpierw czyta to, co przegapił (np. FINISHED wysłany w czasie awarii).
# Release 2: wm.ws.* jest zaszyfrowane kluczem stacji (table.key_of): komendy szyfrujemy,
# zdarzenia odszyfrowujemy; wiadomość, której nie da się odszyfrować -> błąd stacji
# "Unintelligible messages" (dashboard, terminal, audyt). Do FO wszystko idzie jawnie.
"""CENTRAL's Kafka side: answers irrigation requests and follows station telemetry."""

import sqlite3
import time
from collections import deque

from confluent_kafka import Consumer, KafkaException, Producer

from wm_central import admin, audit, db
from wm_central.stations import StationTable
from wm_common import kafka_msgs as km
from wm_common.regions import REGIONS

RETRY_DELAY = 3.0  # seconds between attempts to reach Kafka
# A request older than this was sent while Central was down. Nobody waits for its answer
# any more (the FO gives up after 10 s), and the PDF says no new requests are accepted
# while Central is down, so it is denied, not started late.
REQUEST_MAX_AGE = 10.0

# Ostatnie 10 próśb z werdyktem – tabela "Activation requests" na dashboardzie.
# The last activation requests and their verdicts, shown on the dashboard.
# deque(maxlen=...) drops the oldest entry by itself; appendleft() is thread-safe.
recent_requests: deque[dict] = deque(maxlen=10)


# Dopisuje prośbę i werdykt (AUTHORIZED albo DENIED: powód) do recent_requests.
# Wołana na końcu handle_request.
def remember(msg: dict, verdict: str) -> None:
    recent_requests.appendleft({
        "time": time.strftime("%H:%M:%S"), "request_id": msg["request_id"],
        "operator_id": msg["operator_id"], "ws_id": msg["ws_id"],
        "duration": msg["duration"], "verdict": verdict,
        "ip": msg.get("ip", audit.UNKNOWN_IP),  # Release 2: shown by API_Central
    })


# Zapis werdyktu w logu audytowym: kto prosił (operator), z jakiego IP (pole "ip", które
# FO i silnik dodają do prośby; stare wersje go nie mają -> "-"), o co i jaki był wynik.
def audit_request(msg: dict, origin: str, verdict: str, reason: str = "") -> None:
    where = "station menu" if origin == km.WS_EVENTS else "FO/admin"
    details = (f"{msg['request_id']}: {msg['ws_id']} for {msg['duration']} s "
               f"({msg['region']}, via {where})")
    if reason:
        details += f" - {reason}"
    audit.event(msg["operator_id"], msg.get("ip", audit.UNKNOWN_IP),
                f"IRRIGATION_{verdict}", details)


# Wysyła REQUEST_STATUS (RECEIVED/AUTHORIZED/DENIED) temu, kto prosił: prośba z menu
# silnika (przyszła z wm.ws.events) -> odpowiedź w wm.ws.commands dla tej stacji;
# prośba FO albo admina -> wm.fo.notifications dla operatora. Partycja = region prośby
# (region operatora albo stacji, z której prosi). Do stacji – zaszyfrowane jej kluczem.
def notify(producer: Producer, table: StationTable, msg: dict, origin: str,
           status: km.Status, reason: str = "") -> None:
    """Send a REQUEST_STATUS about request `msg` back to whoever asked."""
    if origin == km.WS_EVENTS:  # asked at the station itself (engine menu "w")
        topic, key, secret = km.WS_COMMANDS, msg["ws_id"], table.key_of(msg["ws_id"])
    else:
        topic, key, secret = km.FO_NOTIFICATIONS, msg["operator_id"], None
    km.publish(
        producer,
        topic,
        msg["region"],
        key,
        km.MsgType.REQUEST_STATUS,
        secret=secret,
        request_id=msg["request_id"],
        operator_id=msg["operator_id"],
        ws_id=msg["ws_id"],
        region=msg["region"],
        status=status,
        reason=reason,
    )


# Sprawdzenia, które nie potrzebują tabeli stacji: prośba nie jest stara (wysłana, gdy
# Central nie działał), znany operator (albo "CENTRAL" z komendy admina) z regionu,
# z którego przyszła prośba, i dodatni całkowity czas. Zwraca powód odmowy albo None.
def check_request(msg: dict, age: float, db_conn: sqlite3.Connection) -> str | None:
    """Checks that don't need the station table. Returns why the request
    must be denied, or None if it can go ahead."""
    if age > REQUEST_MAX_AGE:
        return f"sent {age:.0f} s ago, while Central was down"
    operator_id = msg["operator_id"]
    if operator_id != admin.ADMIN_OPERATOR:
        operator = db.get_operator(db_conn, operator_id)
        if operator is None:
            return "unknown operator"
        if operator["region"] != msg["region"]:
            return f"operator {operator_id} works in region {operator['region']}"
    duration = msg["duration"]
    if not isinstance(duration, int) or duration <= 0:
        return "invalid duration"
    return None


# Pełna obsługa IRRIGATION_REQUEST: 1) RECEIVED do operatora, 2) check_request,
# 3) table.reserve (stacja z regionu prośby, AVAILABLE; staje się WATERING), 4) przy odmowie
# DENIED z powodem, przy zgodzie zapis w bazie (irrigations), START do silnika
# (wm.ws.commands) i AUTHORIZED do proszącego. Wynik trafia też na dashboard (remember).
# `origin` = temat, z którego przyszła prośba (decyduje, gdzie idą odpowiedzi),
# `age` = ile sekund temu ją wysłano.
def handle_request(
    msg: dict, origin: str, age: float, table: StationTable, db_conn: sqlite3.Connection,
    producer: Producer
) -> None:
    rid = msg["request_id"]
    print(
        f"[WM_Central] request {rid}: operator {msg['operator_id']} "
        f"({msg['region']}) wants {msg['ws_id']} for {msg['duration']} s"
    )
    notify(producer, table, msg, origin, km.Status.RECEIVED)

    # reserve() runs only if the other checks passed ("or" stops at the first reason)
    reason = check_request(msg, age, db_conn) or table.reserve(
        msg["ws_id"], rid, msg["operator_id"], msg["region"]
    )
    if reason:
        print(f"[WM_Central] request {rid} DENIED: {reason}")
        notify(producer, table, msg, origin, km.Status.DENIED, reason)
        remember(msg, f"DENIED: {reason}")
        audit_request(msg, origin, "DENIED", reason)
        return

    # the station is reserved (so it is in msg["region"]): remember the irrigation
    # (it must survive a restart of Central) and tell the engine to start
    db.add_irrigation(db_conn, rid, msg["ws_id"], msg["operator_id"], msg["duration"])
    km.publish(
        producer,
        km.WS_COMMANDS,
        msg["region"],
        msg["ws_id"],
        km.MsgType.START,
        secret=table.key_of(msg["ws_id"]),
        ws_id=msg["ws_id"],
        request_id=rid,
        operator_id=msg["operator_id"],
        duration=msg["duration"],
    )
    print(f"[WM_Central] request {rid} AUTHORIZED, START sent to {msg['ws_id']}")
    notify(producer, table, msg, origin, km.Status.AUTHORIZED)
    remember(msg, "AUTHORIZED")
    audit_request(msg, origin, "AUTHORIZED")


# Przekazuje wiadomość stacji (TELEMETRY, FINISHED albo RESUMED) bez zmian operatorowi, który
# zlecił podlewanie: wm.fo.notifications, partycja regionu stacji. FO nie czyta
# wm.ws.events (w Release 2 te wiadomości będą zaszyfrowane kluczem stacji).
def relay_to_operator(msg: dict, table: StationTable, producer: Producer) -> None:
    region = table.region_of(msg["ws_id"])
    if region is None:
        return
    fields = {k: v for k, v in msg.items() if k != "type"}
    km.publish(producer, km.FO_NOTIFICATIONS, region, msg["operator_id"], msg["type"],
               **fields)


# Czy podlewanie `request_id` na stacji `ws_id` wciąż trwa według bazy? Tabela stacji
# w pamięci po restarcie Central jest pusta, a baza pamięta podlewania sprzed restartu.
def running_in_db(db_conn: sqlite3.Connection, request_id: str, ws_id: str) -> bool:
    row = db.get_irrigation(db_conn, request_id)
    return row is not None and row["ws_id"] == ws_id and row["reason"] is None


# TELEMETRY od silnika (co 1 s podczas podlewania): zapisuje przepływ i objętość
# w tabeli (widać je na dashboardzie), wypisuje je w terminalu i przekazuje operatorowi.
# Gdy tabela nie zna tej prośby, a baza mówi, że trwa (zatwierdzona przed restartem
# Central), stacja wraca do stanu WATERING (adopt).
def handle_telemetry(msg: dict, table: StationTable, db_conn: sqlite3.Connection,
                     producer: Producer) -> None:
    ws_id, rid = msg["ws_id"], msg["request_id"]
    if not table.set_telemetry(ws_id, rid, msg["flow"], msg["volume"], msg["elapsed"]):
        if not running_in_db(db_conn, rid, ws_id):
            return  # a late message from an irrigation that has ended
        if table.adopt(ws_id, rid, msg["operator_id"]):
            print(f"[WM_Central] {ws_id} is still watering {rid} (authorized before a restart)")
            table.set_telemetry(ws_id, rid, msg["flow"], msg["volume"], msg["elapsed"])
    print(f"[WM_Central] {ws_id} watering: {msg['flow']} L/min, "
          f"{msg['volume']} L ({msg['elapsed']} s)")
    relay_to_operator(msg, table, producer)


# RESUMED od zrestartowanego silnika: jeśli to podlewanie wciąż trwa według bazy,
# stacja znowu je obsługuje (adopt) – po RECOVERED będzie WATERING, nie AVAILABLE –
# a operator dostaje RESUMED (wcześniej dostał INTERRUPTED, server.handle_report).
def handle_resumed(msg: dict, table: StationTable, db_conn: sqlite3.Connection,
                   producer: Producer) -> None:
    ws_id, rid = msg["ws_id"], msg["request_id"]
    if not running_in_db(db_conn, rid, ws_id):
        return  # already finished (or unknown): nothing to resume
    table.adopt(ws_id, rid, msg["operator_id"])
    print(f"[WM_Central] {ws_id} RESUMED request {rid} after an engine restart "
          f"({msg['elapsed']}/{msg['duration']} s, {msg['volume']} L so far)")
    audit.event(ws_id, audit.UNKNOWN_IP, "IRRIGATION_RESUMED",
                f"{rid} after an engine restart, {msg['volume']} L so far")
    relay_to_operator(msg, table, producer)


# FINISHED od silnika: zapisuje wynik w bazie, zwalnia stację w tabeli (AVAILABLE, albo
# LEAK przy powodzie LEAK) i przekazuje podsumowanie operatorowi. O tym, czy to ważny
# FINISHED, decyduje baza (podlewanie trwało) – działa to też po restarcie Central,
# gdy tabela w pamięci już nic o tym podlewaniu nie wie.
def handle_finished(msg: dict, table: StationTable, db_conn: sqlite3.Connection,
                    producer: Producer) -> None:
    rid = msg["request_id"]
    leaked = msg["reason"] == km.EndReason.LEAK
    table.finish(msg["ws_id"], rid, leaked)  # False after a restart: the table forgot it
    if db.finish_irrigation(db_conn, rid, msg["reason"], msg["volume"]):
        print(
            f"[WM_Central] {msg['ws_id']} finished request {rid} "
            f"({msg['reason']}): {msg['volume']} L in {msg['duration']} s"
        )
        audit.event(msg["ws_id"], audit.UNKNOWN_IP, "IRRIGATION_FINISHED",
                    f"{rid} ({msg['reason']}): {msg['volume']} L in {msg['duration']} s")
        relay_to_operator(msg, table, producer)


# Wiadomości stacji `ws_id` nie da się odszyfrować (inny klucz po jej stronie albo zmienione
# bajty): błąd widoczny na dashboardzie i w terminalu, w audycie – raz, przy pierwszej.
# `channel` = skąd przyszła: "Kafka" (wm.ws.events, tu) albo "socket" (monitor, server.py).
def unintelligible(ws_id: str, table: StationTable, channel: str,
                   ip: str = audit.UNKNOWN_IP) -> None:
    error = f"Unable to connect to WS {ws_id}. Unintelligible messages."
    if table.set_error(ws_id, channel, error):
        print(f"[WM_Central] {error} ({channel})")
        audit.event(ws_id, ip, "UNINTELLIGIBLE",
                    f"{channel} message can't be decrypted with the station's key")


# Wiadomość stacji z kanału `channel` znowu dała się odszyfrować: błąd tego kanału znika
# sam (klucze znowu się zgadzają).
def intelligible(ws_id: str, table: StationTable, channel: str,
                 ip: str = audit.UNKNOWN_IP) -> None:
    if table.set_error(ws_id, channel, None):
        print(f"[WM_Central] {ws_id}: {channel} messages can be decrypted again")
        audit.event(ws_id, ip, "INTELLIGIBLE", f"{channel} messages readable again")


# WEATHER od WM_W (przez API_Central, temat wm.central.weather; Release 2). Zmienia
# pogodę stacji w tabeli (table.set_weather). Tylko przy ZMIANIE alertu (WM_W raportuje
# co 4 s): audyt WEATHER_ALERT / WEATHER_OK i komenda dla silnika (wypisze ją; podlewania
# nie przerywa). Nowy błąd WM_W ("Unable to access the weather...") -> audyt WEATHER_ERROR.
def handle_weather(msg: dict, table: StationTable, producer: Producer) -> None:
    ws_id, alert, error = msg["ws_id"], bool(msg["alert"]), msg.get("error")
    # no temperature = WM_W couldn't get the weather (error): keep the last description
    weather = (f"{msg.get('city')}: {msg['temp']} °C, {msg.get('description')}"
               if msg.get("temp") is not None else None)
    changed = table.set_weather(ws_id, alert, weather, error)
    if changed is None:
        print(f"[WM_Central] weather for unknown station {ws_id} ignored")
        return
    alert_changed, error_changed = changed
    ip = msg.get("ip", audit.UNKNOWN_IP)  # WM_W's address, as API_Central saw it
    if alert_changed:
        region = table.region_of(ws_id)
        assert region is not None  # set_weather() found the station
        if alert:
            told = admin.tell_engine(table, producer, ws_id, region,
                                     km.MsgType.WEATHER_ALERT, weather=weather)
            audit.event("WM_W", ip, "WEATHER_ALERT", f"{ws_id}: {weather}{told}")
        else:
            told = admin.tell_engine(table, producer, ws_id, region, km.MsgType.WEATHER_OK)
            audit.event("WM_W", ip, "WEATHER_OK", f"{ws_id}: {weather or 'alert over'}{told}")
    if error_changed and error:
        audit.event("WM_W", ip, "WEATHER_ERROR", f"{ws_id}: {error}")


BROADCAST_INTERVAL = 2.0  # seconds between station lists sent to the operators


# Wątek: co 2 s publikuje STATIONS (table.snapshot()) w wm.fo.notifications – do
# KAŻDEJ partycji, bo operator czyta tylko swoją, a ma widzieć wszystkie stacje.
# FO pokazuje z tego listę stacji (przy starcie i po komendzie "list").
def broadcast_stations(table: StationTable, producer: Producer) -> None:
    """Runs in its own thread: tell every operator the state of every station,
    so they can see which ones are available (PDF step 10)."""
    while True:
        stations = table.snapshot()
        for region in REGIONS:
            km.publish(producer, km.FO_NOTIFICATIONS, region, "stations",
                       km.MsgType.STATIONS, stations=stations)
        time.sleep(BROADCAST_INTERVAL)


STATE_INTERVAL = 1.0  # seconds between state snapshots for API_Central
EVENTS_IN_STATE = 50  # the latest audit events in each snapshot


# Pełny obraz systemu w jednym słowniku (Release 2) – to, co API_Central pokaże Frontowi:
#   stations    – table.details() (stan, klucz: tylko odcisk, błąd, telemetria),
#   irrigations – stacje, które teraz podlewają (mają request_id),
#   operators   – operatorzy z bazy + ich ostatnia prośba (z recent_requests, z IP),
#   requests    – ostatnie prośby z werdyktem (jak tabela na dashboardzie),
#   events      – ostatnie zdarzenia z logu audytowego (najnowsze pierwsze).
def build_state(table: StationTable, db_conn: sqlite3.Connection) -> dict:
    stations = table.details()
    requests = list(recent_requests)
    operators = []
    for row in db.list_operators(db_conn):
        last = next((r for r in requests if r["operator_id"] == row["id"]), None)
        operators.append({"id": row["id"], "name": row["name"], "region": row["region"],
                          "last_request": last})
    return {
        "time": time.strftime("%Y-%m-%d %H:%M:%S"),
        "stations": stations,
        "irrigations": [s for s in stations if s["request_id"]],
        "operators": operators,
        "requests": requests,
        "events": [dict(row) for row in db.list_audit(db_conn, EVENTS_IN_STATE)],
    }


# Wątek (wzór: broadcast_stations): co 1 s publikuje STATE w wm.central.state.
# Czyta go API_Central (M14); Central nie wie, czy ktoś słucha, więc awaria API_Central
# nic tu nie zmienia, a po jego powrocie najnowszy stan dociera w <= 1 s.
# Własne połączenie z bazą (jak consume): sqlite3 nie dzieli się między wątkami.
def publish_state(table: StationTable, producer: Producer) -> None:
    """Runs in its own thread: publish the whole system state for API_Central."""
    db_conn = db.connect()
    try:
        while True:
            km.publish(producer, km.CENTRAL_STATE, km.CENTRAL_REGION, "central",
                       km.MsgType.STATE, **build_state(table, db_conn))
            time.sleep(STATE_INTERVAL)
    finally:
        db_conn.close()


# Zakłada tematy (z partycjami dla regionów) i ponawia co 3 s, dopóki Kafka nie odpowie.
# Wołana na starcie Central, ZANIM ruszą wątki publikujące: wysłanie do partycji,
# której jeszcze nie ma, skończyłoby się cichą utratą wiadomości.
def wait_for_topics(broker: tuple[str, int]) -> None:
    while True:
        try:
            km.ensure_topics(broker)
            return
        except KafkaException as e:
            print(f"[WM_Central] Kafka not reachable ({e}), retrying in {RETRY_DELAY:.0f} s")
            time.sleep(RETRY_DELAY)


# Tworzy konsumenta Kafki dla Central i ponawia co 3 s, dopóki Kafka nie odpowie
# (np. broker jeszcze się uruchamia). Bez tego wątek by umarł, a Central byłby "głuchy".
# Trwała grupa "central": po restarcie dostajemy najpierw wiadomości z czasu awarii.
def connect_consumer(broker: tuple[str, int]) -> Consumer:
    """Kafka may still be starting (or be unreachable for a while): keep trying,
    like the monitor does with Central. Without this the thread would die and
    Central would keep running deaf to every request."""
    while True:
        try:
            return km.make_consumer(broker, "central", [km.FO_REQUESTS, km.WS_EVENTS,
                                                        km.CENTRAL_WEATHER], durable=True)
        except (ConnectionError, KafkaException) as e:
            print(f"[WM_Central] Kafka not reachable ({e}), retrying in {RETRY_DELAY:.0f} s")
            time.sleep(RETRY_DELAY)


# Wątek: w nieskończonej pętli km.poll_with_topic() i rozdział wiadomości po typie na
# handle_request / handle_telemetry / handle_finished / handle_weather (Release 2). Ma własne połączenie z bazą.
# Brak pola (KeyError) albo zły region (ValueError) nie zabija pętli – wiadomość
# jest pomijana. Wiadomości wm.ws.events odszyfrowuje klucz stacji z tabeli (table.key_of,
# klucz Kafki = ws_id); nieodszyfrowana -> unintelligible(), odszyfrowana -> intelligible().
def consume(broker: tuple[str, int], table: StationTable, producer: Producer) -> None:
    """Runs in its own thread: read requests and station events forever."""
    db_conn = db.connect()  # this thread's own DB connection
    consumer = connect_consumer(broker)
    print(f"[WM_Central] listening on Kafka topics {km.FO_REQUESTS}, {km.WS_EVENTS}, "
          f"{km.CENTRAL_WEATHER}")
    try:
        while True:
            try:
                received = km.poll_with_topic(consumer, secret_of=table.key_of)
            except km.UnintelligibleMessage as e:
                unintelligible(e.key, table, "Kafka")
                continue
            if received is None:
                continue
            if received.topic == km.WS_EVENTS:
                intelligible(received.key, table, "Kafka")
            msg = received.msg
            try:
                if msg["type"] == km.MsgType.IRRIGATION_REQUEST:
                    handle_request(msg, received.topic, received.age, table, db_conn,
                                   producer)
                elif msg["type"] == km.MsgType.TELEMETRY:
                    handle_telemetry(msg, table, db_conn, producer)
                elif msg["type"] == km.MsgType.FINISHED:
                    handle_finished(msg, table, db_conn, producer)
                elif msg["type"] == km.MsgType.RESUMED:
                    handle_resumed(msg, table, db_conn, producer)
                elif msg["type"] == km.MsgType.WEATHER:
                    handle_weather(msg, table, producer)
                # KEY_CHECK: nothing to do - intelligible() above already cleared the error
            except (KeyError, ValueError) as e:  # a missing field, or an unknown region
                print(f"[WM_Central] ignoring incomplete message ({e!r})")
    finally:
        consumer.close()
        db_conn.close()
