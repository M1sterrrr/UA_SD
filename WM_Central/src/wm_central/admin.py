# Komendy administratora Central: start / block / activate / revoke dla jednej stacji albo "all".
# Ten sam kod obsługuje dwa wejścia: konsolę w terminalu Central (console) i przyciski
# na dashboardzie (dashboard.py -> run_command).
"""CENTRAL's admin commands (PDF point 11): start, block, activate one or all stations."""

from confluent_kafka import Producer

from wm_central import audit, db
from wm_central.stations import StationTable
from wm_common import kafka_msgs as km

# ID "operatora" używane, gdy podlewanie zleca sam Central; check_request
# w kafka_handler.py przepuszcza je, choć nie ma go w bazie.
ADMIN_OPERATOR = "CENTRAL"  # operator_id used when Central itself starts an irrigation
HELP = (
    "commands: start <ws_id|all> <seconds>, block <ws_id|all>, "
    "activate <ws_id|all>, revoke <ws_id|all>, help"
)


# Komenda "start": Central nie uruchamia stacji bezpośrednio – publikuje zwykłą prośbę
# IRRIGATION_REQUEST w wm.fo.requests (tak jak FO), z regionem tej stacji. Odbiera ją jego
# własny wątek kafka_handler.consume i sprawdza jak każdą inną (stacja musi być AVAILABLE).
def start(table: StationTable, producer: Producer, ws_id: str, duration: int) -> str:
    """Behave exactly like an operator: send a normal IRRIGATION_REQUEST, which our own
    Kafka thread then checks like any other (the station must be AVAILABLE)."""
    region = table.region_of(ws_id)
    if region is None:
        return f"{ws_id}: can't start (unknown station)"
    request_id = km.new_request_id()
    km.publish(producer, km.FO_REQUESTS, region, ADMIN_OPERATOR, km.MsgType.IRRIGATION_REQUEST,
               request_id=request_id, operator_id=ADMIN_OPERATOR,
               ws_id=ws_id, duration=duration, region=region)
    return f"{ws_id}: irrigation request {request_id} sent"


# Wysyła komendę (BLOCK / ACTIVATE / WEATHER_ALERT / WEATHER_OK + dodatkowe pola
# `fields`) do silnika, zaszyfrowaną kluczem stacji. Stacja
# z unieważnionym kluczem (revoke) nie ma klucza, więc i tak by jej nie odczytała: wtedy
# zmienia się tylko tabela Central (to ona decyduje o OUT_OF_SERVICE) i mówimy o tym w wyniku.
def tell_engine(table: StationTable, producer: Producer, ws_id: str, region: str,
                msg_type: km.MsgType, **fields) -> str:
    key = table.key_of(ws_id)
    if key is None:
        return " (engine not told: its keys are revoked)"
    km.publish(producer, km.WS_COMMANDS, region, ws_id, msg_type, secret=key, ws_id=ws_id,
               **fields)
    return ""


# Komenda "block": oznacza stację w tabeli (table.block -> OUT_OF_SERVICE) i wysyła
# BLOCK do silnika przez wm.ws.commands. Silnik przerywa podlewanie (FINISHED
# z powodem BLOCKED) i nie podlewa, dopóki nie dostanie ACTIVATE.
def block(table: StationTable, producer: Producer, ws_id: str) -> str:
    """OUT_OF_SERVICE: ends any irrigation in progress (the engine gets BLOCK)."""
    if reason := table.block(ws_id):
        return f"{ws_id}: can't block ({reason})"
    region = table.region_of(ws_id)
    assert region is not None  # block() succeeded, so the station exists
    return f"{ws_id}: blocked" + tell_engine(table, producer, ws_id, region, km.MsgType.BLOCK)


# Komenda "activate": cofa blokadę w tabeli (OUT_OF_SERVICE -> AVAILABLE) i wysyła
# ACTIVATE do silnika, który znów może podlewać.
def activate(table: StationTable, producer: Producer, ws_id: str) -> str:
    if reason := table.activate(ws_id):
        return f"{ws_id}: can't activate ({reason})"
    region = table.region_of(ws_id)
    assert region is not None  # activate() succeeded, so the station exists
    return f"{ws_id}: activated" + tell_engine(table, producer, ws_id, region,
                                               km.MsgType.ACTIVATE)


# Komenda "revoke" (Release 2): unieważnia klucz symetryczny stacji. Kolejność:
# 1) REVOKED do silnika – ostatnia wiadomość starym kluczem (silnik zapomina klucz i zamyka
#    zawór), 2) tabela zapomina klucz, stacja OUT_OF_SERVICE (table.revoke), 3) klucz znika
#    z bazy, 4) trwające podlewanie kończy sam Central (silnik bez klucza nie wyśle FINISHED):
#    wynik w bazie i FINISHED (REVOKED) do operatora. Monitor dostanie KO#keys revoked przy
#    następnym PING (server.handle_monitor); usługę przywraca jego menu "a" (nowy AUTH = nowy klucz).
def revoke(table: StationTable, producer: Producer, ws_id: str) -> str:
    key, region = table.key_of(ws_id), table.region_of(ws_id)
    if key is None or region is None:
        return f"{ws_id}: can't revoke (unknown station or no key)"
    km.publish(producer, km.WS_COMMANDS, region, ws_id, km.MsgType.REVOKED,
               secret=key, ws_id=ws_id)
    interrupted = table.revoke(ws_id)
    conn = db.connect()  # own connection: we run in the console's or dashboard's thread
    try:
        db.delete_key(conn, ws_id)
        if interrupted is None:
            return f"{ws_id}: keys revoked"
        rid, operator_id, volume, elapsed = interrupted
        db.finish_irrigation(conn, rid, km.EndReason.REVOKED, volume)
    finally:
        conn.close()
    km.publish(producer, km.FO_NOTIFICATIONS, region, operator_id, km.MsgType.FINISHED,
               ws_id=ws_id, request_id=rid, operator_id=operator_id, volume=volume,
               duration=elapsed, reason=km.EndReason.REVOKED)
    return f"{ws_id}: keys revoked, irrigation {rid} ended ({volume} L)"


# Parsuje jedną linię komendy, np. "block WS2" albo "start all 30", i woła
# start/block/activate/revoke dla każdej stacji docelowej ("all" = table.ids()).
# Zwraca listę komunikatów. Wołana przez console() i dashboard (POST /api/command).
# Każdy wynik trafia do logu audytowego jako akcja administratora; `ip` = skąd przyszła
# komenda ("console" dla klawiatury Central, IP przeglądarki dla dashboardu).
def run_command(line: str, table: StationTable, producer: Producer,
                ip: str = "console") -> list[str]:
    """Execute one admin command line. Returns one result message per station."""
    words = line.split()
    if not words or words[0] == "help":
        return [HELP]
    cmd, args = words[0].lower(), words[1:]
    if not args:
        return [HELP]
    # "all" means every station Central knows; disconnected ones will just say so
    targets = table.ids() if args[0].lower() == "all" else [args[0]]

    if cmd == "start" and len(args) == 2 and args[1].isdigit():
        results = [start(table, producer, ws_id, int(args[1])) for ws_id in targets]
    elif cmd == "block" and len(args) == 1:
        results = [block(table, producer, ws_id) for ws_id in targets]
    elif cmd == "activate" and len(args) == 1:
        results = [activate(table, producer, ws_id) for ws_id in targets]
    elif cmd == "revoke" and len(args) == 1:
        results = [revoke(table, producer, ws_id) for ws_id in targets]
    else:
        return [HELP]
    for result in results:
        audit.event("admin", ip, f"ADMIN_{cmd.upper()}", result)
    return results


# Wątek konsoli: czyta linie z klawiatury terminala Central i wykonuje je przez
# run_command(). Gdy nie ma terminala (np. kontener na AWS ECS), input() rzuca
# EOFError i wątek po prostu się kończy – reszta Central działa dalej.
def console(table: StationTable, producer: Producer) -> None:
    """Runs in its own thread: admin commands typed into Central's terminal.
    (On Railway there is no terminal: stdin is closed and this thread just ends.)"""
    while True:
        print(f"[WM_Central] admin {HELP}")  # before every command
        try:
            line = input("[WM_Central] > ")
        except EOFError:
            return
        for result in run_command(line, table, producer):
            print(f"[WM_Central] admin: {result}")
