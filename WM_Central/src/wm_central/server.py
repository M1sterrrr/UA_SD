# Serwer gniazd Central dla monitorów (WM_WS_M); każdy monitor dostaje własny wątek.
# Przebieg połączenia: AUTH#<ws_id>#<token>#<ip> -> sprawdzenie tokenu w WM_Registry
# (registry.verify, z kopią w bazie na wypadek awarii Registry) -> OK#<lokalizacja>#<region>#<klucz>
# (od M8: klucz symetryczny tej stacji, db.ws_keys), potem w pętli PING (co 2 s), LEAK albo RECOVERED. Cisza dłuższa niż 6 s
# = monitor zniknął -> stacja DISCONNECTED.
# Release 2: całe połączenie idzie przez TLS (moduł ssl, certyfikat z certs/make_certs.sh),
# więc token z AUTH i wszystko po nim jest zaszyfrowane. SSLSocket ma te same recv/sendall
# co zwykłe gniazdo, więc protocol.py i messages.py zostają bez zmian.
# Od M10 wiadomości PO AUTH (PING, LEAK, RECOVERED i odpowiedzi) są dodatkowo szyfrowane
# kluczem stacji (send/recv z `key`): kto nie ma klucza tej stacji, nie podszyje się pod
# jej monitor nawet z działającym połączeniem TLS.
"""CENTRAL's socket server: one thread per connected WM_WS_M."""
import socket
import ssl
import threading

from confluent_kafka import Producer

from wm_central import audit, db, registry
from wm_central.kafka_handler import intelligible, unintelligible
from wm_central.stations import StationTable
from wm_common import kafka_msgs as km
from wm_common.crypto import Unintelligible, fingerprint
from wm_common.messages import KEYS_REVOKED, Message, OpCode, recv, send
from wm_common.net import listen_socket, pem_file, unmap
from wm_common.states import WSState

AUTH_TIMEOUT = 10.0  # a monitor must authenticate within this many seconds
MONITOR_TIMEOUT = 6.0  # monitors PING every 2 s: ~3 missed in a row = disconnected


# Pierwsza wiadomość musi być AUTH#<ws_id>#<token>#<ip>; token sprawdza registry.verify
# (WM_Registry, a gdy nie odpowiada – kopia w bazie). Zwraca (ws_id, lokalizacja, region,
# ip) albo wysyła KO z powodem (np. "token expired") i zwraca None. `ip` to adres, który
# podał sam monitor (na Railway proxy TCP ukrywa prawdziwy adres klienta); adres
# z gniazda (`sock_ip`) dopisujemy do opisu w audycie. Wołana z handle_monitor().
def authenticate(conn: socket.socket, sock_ip: str) -> tuple[str, str, str, str] | None:
    """First message must be AUTH#<ws_id>#<token>#<ip> with a token WM_Registry accepts.
    Returns (ws_id, location, region, ip); sends KO and returns None if not."""
    msg = recv(conn)
    if msg.op != OpCode.AUTH or len(msg.fields) != 3:
        audit.event("?", sock_ip, "AUTH_FAILED", f"bad first message {msg.op}")
        send(conn, Message(OpCode.KO, ["expected AUTH#<ws_id>#<token>#<ip>"]))
        return None

    ws_id, token, ip = msg.fields
    try:
        location, region, source = registry.verify(ws_id, token)
    except registry.AuthDenied as e:
        print(f"[WM_Central] REJECTED station {ws_id!r}: {e}")
        audit.event(ws_id, ip, "AUTH_FAILED", f"{e} (connection from {sock_ip})")
        send(conn, Message(OpCode.KO, [str(e)]))
        return None
    print(f"[WM_Central] {ws_id}: token verified by {source}")
    return ws_id, location, region, ip


# Która wiadomość monitora ustawia jaki stan stacji (używa tego handle_report).
REPORT_STATES = {
    OpCode.LEAK: WSState.LEAK,
    OpCode.RECOVERED: WSState.AVAILABLE,
}


# Obsługuje jedną wiadomość od uwierzytelnionego monitora i zwraca odpowiedź:
# PING -> OK (samo dotarcie dowodzi, że monitor żyje), LEAK/RECOVERED -> table.set_state.
# Jeśli awaria (LEAK) przyszła w trakcie podlewania, wysyła przez Kafkę STOP do
# silnika (wm.ws.commands), żeby na pewno zamknął zawór, i odpina prośbę od stacji
# (table.interrupt) – wróci do niej, jeśli zrestartowany silnik ją wznowi (RESUMED).
# Operator, który zlecił podlewanie, dostaje INTERRUPTED (wm.fo.notifications).
def handle_report(
    msg: Message, ws_id: str, table: StationTable, producer: Producer
) -> Message:
    """Apply one message from an authenticated monitor. Returns the reply to send."""
    if msg.op == OpCode.PING and msg.fields == [ws_id]:
        return Message(OpCode.OK)  # heartbeat: the recv() that got it already proved we're alive
    if msg.op not in REPORT_STATES or msg.fields != [ws_id]:
        return Message(OpCode.KO, ["unexpected message"])
    previous = table.set_state(ws_id, REPORT_STATES[msg.op])
    region = table.region_of(ws_id)
    if msg.op == OpCode.LEAK and previous == WSState.WATERING and region is not None:
        # a fault during irrigation: make sure the engine closes the valve
        km.publish(producer, km.WS_COMMANDS, region, ws_id, km.MsgType.STOP,
                   secret=table.key_of(ws_id), ws_id=ws_id, reason=km.EndReason.LEAK)
        interrupted = table.interrupt(ws_id)
        if interrupted is not None:
            rid, operator_id = interrupted
            # tell the operator, so they don't just see the telemetry stop
            km.publish(producer, km.FO_NOTIFICATIONS, region, operator_id,
                       km.MsgType.INTERRUPTED, ws_id=ws_id, request_id=rid,
                       operator_id=operator_id)
            print(f"[WM_Central] {ws_id} failed while watering {rid}: STOP sent, "
                  f"{operator_id} informed")
    return Message(OpCode.OK)


# Ciało wątku jednego monitora, od połączenia do rozłączenia: authenticate -> klucz stacji
# (station_key) -> table.connect (odrzuca drugi monitor z tym samym ID) ->
# OK#lokalizacja#region#klucz -> pętla
# recv / handle_report / send, od tej chwili szyfrowane kluczem stacji. Wiadomości, której nie
# da się odszyfrować, nie wykonujemy: błąd stacji (kanał "socket") + KO, połączenie trwa.
# Gdy admin unieważni klucz (revoke, M12), tabela nie ma już klucza tej stacji: na następną
# wiadomość monitora (najpóźniej PING po 2 s) odpowiadamy KO#keys revoked i rozłączamy go. Blok finally zawsze ustawia DISCONNECTED, gdy połączenie
# się skończy (rozłączenie, błąd albo timeout). Audyt: AUTH_OK / AUTH_FAILED, każda
# wiadomość inna niż PING (LEAK, RECOVERED) i DISCONNECTED – zawsze z IP monitora.
def handle_monitor(
    conn: socket.socket, addr: tuple, table: StationTable, producer: Producer,
    tls: ssl.SSLContext,
) -> None:
    """Runs in its own thread for the whole life of one monitor connection."""
    ip = addr[0]  # until AUTH tells us the monitor's own IP
    # TLS handshake here, in this monitor's own thread: a slow or broken client can't
    # block the main thread that accepts everyone else. From now on `conn` is the
    # encrypted socket (wrap_socket takes over the plain one).
    try:
        conn.settimeout(AUTH_TIMEOUT)  # also limits the handshake
        conn = tls.wrap_socket(conn, server_side=True)
    except (ssl.SSLError, OSError) as e:  # not TLS at all (e.g. plain nc), or timed out
        reason = getattr(e, "reason", None) or e
        print(f"[WM_Central] TLS handshake with {addr} failed ({reason})")
        audit.event("?", ip, "TLS_FAILED", f"handshake failed: {reason}")
        conn.close()
        return
    with conn:
        try:
            station = authenticate(conn, ip)
            if station is None:
                return
            ws_id, location, region, ip = station
            # the station's own symmetric key: the same one on every reconnect
            key_conn = db.connect()  # own connection: we are in a monitor's thread
            try:
                key = db.station_key(key_conn, ws_id)
            finally:
                key_conn.close()

            if not table.connect(ws_id, location, region, key):
                print(f"[WM_Central] REJECTED {ws_id}: already connected")
                audit.event(ws_id, ip, "AUTH_FAILED", "already connected")
                send(conn, Message(OpCode.KO, ["already connected"]))
                return

            try:  # from here on the station is marked connected in the table
                # the monitor passes all three on to its engine (IDENTIFY). The key is
                # safe here: this socket is TLS-encrypted (M7)
                send(conn, Message(OpCode.OK, [location, region, key["key"]]))
                print(f"[WM_Central] station {ws_id} ({location}, {region}) authenticated, "
                      f"key {fingerprint(key['key'])} issued {key['created']}")
                audit.event(ws_id, ip, "AUTH_OK", f"{location}, {region}, "
                                                  f"key {fingerprint(key['key'])}")
                conn.settimeout(MONITOR_TIMEOUT)  # silence this long = monitor is gone
                secret = key["key"]
                while True:
                    try:
                        msg = recv(conn, secret)
                    except Unintelligible:  # the monitor uses another key (or bytes changed)
                        unintelligible(ws_id, table, "socket", ip)
                        send(conn, Message(OpCode.KO, ["unintelligible message"]), secret)
                        continue
                    intelligible(ws_id, table, "socket", ip)
                    if table.key_of(ws_id) != secret:  # the admin revoked this key
                        print(f"[WM_Central] {ws_id}: keys revoked, monitor disconnected")
                        send(conn, Message(OpCode.KO, [KEYS_REVOKED]), secret)
                        return
                    reply = handle_report(msg, ws_id, table, producer)
                    if msg.op != OpCode.PING:  # heartbeats would flood the logs
                        print(f"[WM_Central] {ws_id}: {msg.to_text()}")
                        audit.event(ws_id, ip, str(msg.op), f"reply {reply.to_text()}")
                    send(conn, reply, secret)
            finally:
                table.set_state(ws_id, WSState.DISCONNECTED)
                audit.event(ws_id, ip, "DISCONNECTED", "monitor connection closed")
        except (ConnectionError, TimeoutError, ValueError) as e:
            print(f"[WM_Central] connection from {addr} closed ({e})")


# Kontekst TLS serwera: certyfikat i klucz prywatny z WM_TLS_CERT / WM_TLS_KEY
# (te same pliki co Registry) albo – na Railway, gdzie nie ma plików – ich treść PEM
# w WM_TLS_CERT_PEM / WM_TLS_KEY_PEM (net.pem_file). Bez nich Central nie startuje: na
# gnieździe 5500 nikt poza nami nie zrobi TLS (na Railway proxy TCP przekazuje surowe bajty).
def tls_context() -> ssl.SSLContext:
    cert, key = pem_file("WM_TLS_CERT"), pem_file("WM_TLS_KEY")
    if not cert or not key:
        raise SystemExit("[WM_Central] set WM_TLS_CERT and WM_TLS_KEY (or WM_TLS_CERT_PEM and "
                         "WM_TLS_KEY_PEM; certs/make_certs.sh): the monitors' socket is TLS-only")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)  # TLS 1.2+ only, safe defaults
    context.load_cert_chain(cert, key)
    return context


# Główna pętla Central (wątek główny): nasłuchuje na porcie (domyślnie 5500, IPv4 i IPv6 –
# net.listen_socket) i dla każdego nowego monitora startuje wątek handle_monitor (tam
# dopiero TLS). SO_REUSEADDR pozwala od razu ponownie zająć port po restarcie programu.
def serve(port: int, table: StationTable, producer: Producer) -> None:
    """Accept monitors forever, each one in a new thread."""
    tls = tls_context()
    server = listen_socket(port)
    print(f"[WM_Central] waiting for monitors on port {port} (TLS)")

    while True:
        conn, addr = server.accept()
        addr = (unmap(addr[0]), addr[1])  # "::ffff:1.2.3.4" -> "1.2.3.4"
        threading.Thread(
            target=handle_monitor, args=(conn, addr, table, producer, tls), daemon=True
        ).start()
