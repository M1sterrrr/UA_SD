# Monitor stacji (WM_WS_M) – "strażnik" jednej stacji. Jest KLIENTEM Central (gniazdo:
# AUTH, PING co 2 s, LEAK/RECOVERED) i SERWEREM dla swojego silnika (gniazdo: IDENTIFY,
# potem HEALTH co 1 s). Gdy silnik odpowie KO albo zamilknie, monitor zgłasza Central
# awarię (LEAK). Monitor w ogóle nie używa Kafki.
# Wątki: główny przyjmuje silniki (accept), każdy silnik ma własny wątek, jeden wątek
# rozmawia z Central, jeden obsługuje menu z klawiatury.
# Release 2: zanim stacja połączy się z Central, musi być zarejestrowana w WM_Registry
# (menu "r", HTTPS – registry.py); token trzyma plik wm_ws_m_<id>.json.
# Od M8 Central po AUTH odsyła klucz symetryczny stacji; monitor trzyma go TYLKO w pamięci
# i przekazuje silnikowi w IDENTIFY (silnik szyfruje nim Kafkę od M9). Od M10 monitor
# szyfruje nim też swoje wiadomości do Central (PING, LEAK, RECOVERED) i odszyfrowuje odpowiedzi.
# M12: gdy admin Central unieważni klucze (revoke), Central odpowiada KO#keys revoked
# i rozłącza nas; monitor NIE łączy się sam ponownie – czeka na menu "a" (nowy AUTH daje
# nowy klucz, który od razu idzie do silnika w nowym IDENTIFY).
import argparse
import os
import socket
import threading
import time

from wm_common.cli import host_port, my_ip
from wm_common.crypto import Unintelligible, fingerprint, tls_context
from wm_common.messages import (
    CENTRAL_DOWN,
    CENTRAL_UP,
    KEYS_REVOKED,
    Message,
    OpCode,
    recv,
    send,
)
from wm_common.regions import REGIONS
from wm_ws_m.registry import RegistryClient, RegistryError

HEALTH_INTERVAL = 1.0  # seconds between health checks (PDF: every second)
HEALTH_TIMEOUT = 3.0   # seconds without an answer before we consider the engine dead
AUTH_TIMEOUT = 5.0     # seconds to connect to and get an answer from Central
PING_INTERVAL = 2.0    # heartbeat to Central (Central drops us after ~3 missed ones)
RETRY_DELAY = 3.0      # seconds between reconnection attempts
# Central's refusals that retrying can't fix: the token itself is no good
# (the reasons come from WM_Registry's POST /auth, passed on by Central)
TOKEN_REJECTED = ("station not registered", "invalid token", "token expired")

MENU = ("[WM_WS_M] menu: r = register in WM_Registry, d = unregister, "
        "s = status (Central, engine, registration), a = authenticate again (after revoke)")


# Połączenie monitora z Central. Gniazda używa TYLKO jeden wątek (run), więc nie
# potrzeba blokady. Inne wątki nie wysyłają nic same: zmieniają `healthy` i ustawiają
# zdarzenie health_changed, a wątek Central wysyła AKTUALNY stan. Dzięki temu po
# zerwaniu połączenia nie wysyłamy starych, nieaktualnych zgłoszeń, tylko stan "teraz".
class CentralLink:
    """The monitor's connection to CENTRAL. Only the thread running run() touches
    the socket; other threads just report the engine's health through report_health()."""

    # Zapamiętuje adres Central, ID stacji i klienta Registry (skąd bierze token);
    # samo połączenie powstaje dopiero w connect().
    # `ca` = plik certyfikatu, któremu ufamy (ten sam cert.pem co dla Registry).
    def __init__(self, address: tuple[str, int], ws_id: str, registry: RegistryClient,
                 ca: str | None) -> None:
        self.address = address
        self.ws_id = ws_id
        self.registry = registry
        # TLS (Release 2): sprawdza certyfikat Central i to, że jest wystawiony na nazwę,
        # pod którą się łączymy (np. localhost, central) – inaczej połączenie się nie uda
        self.tls = tls_context(ca)
        self.sock: socket.socket | None = None
        self.location = ""
        self.region = ""
        self.key = ""  # the station's symmetric key from Central (memory only, never a file)
        self.connected = threading.Event()  # set while Central has accepted us
        self.may_connect = threading.Event()  # cleared after a revoke, set by the menu "a"
        self.may_connect.set()
        self.healthy: bool | None = None    # last engine health we know (None = no engine yet)
        self.health_changed = threading.Event()  # "healthy changed, tell Central"

    # Łączy się z Central i wysyła AUTH#<ws_id>#<token>#<ip>, ponawiając co 3 s, aż Central
    # odpowie OK#<lokalizacja>#<region>#<klucz>. Bez tokenu najpierw czeka na rejestrację (menu "r").
    # Odmowa z powodu tokenu (nieważny, wygasł, stacja niezarejestrowana) – ponawianie nic
    # nie da: zapominamy token i czekamy na nową rejestrację. Inne odmowy (np. "already
    # connected" – Central jeszcze pamięta stare połączenie; Registry nie odpowiada,
    # a Central nas nie zna) mogą minąć same, więc tylko ponawiamy.
    def connect(self) -> None:
        """Keep trying until Central accepts us."""
        while True:
            self.may_connect.wait()  # after a revoke: only when the operator chooses "a"
            token = self.registry.token
            if token is None:
                print(f"[WM_WS_M] station {self.ws_id} is not registered: choose 'r' to "
                      f"register in WM_Registry ({self.registry.url})")
                self.registry.registered.wait()  # until the menu's "r" succeeds
                continue
            try:
                plain = socket.create_connection(self.address, timeout=AUTH_TIMEOUT)
                # TLS handshake; a wrong/untrusted certificate raises ssl.SSLError (an OSError)
                sock = self.tls.wrap_socket(plain, server_hostname=self.address[0])
                send(sock, Message(OpCode.AUTH, [self.ws_id, token, my_ip()]))
                reply = recv(sock)
            except (OSError, ValueError) as e:  # refused, timed out, TLS, not our protocol
                print(f"[WM_WS_M] Unable to connect to WM_Central ({e}), "
                      f"retrying in {RETRY_DELAY:.0f} s")
                time.sleep(RETRY_DELAY)
                continue
            if reply.op == OpCode.OK:
                break
            sock.close()
            reason = ", ".join(reply.fields)
            if reason in TOKEN_REJECTED:
                print(f"[WM_WS_M] Central rejected station {self.ws_id}: {reason}. "
                      "Register again (r)")
                self.registry.forget()  # useless now; connect() waits for a new one
                continue
            print(f"[WM_WS_M] Central refused us ({reason}), retrying in {RETRY_DELAY:.0f} s")
            time.sleep(RETRY_DELAY)

        sock.settimeout(AUTH_TIMEOUT)  # every later answer from Central must be quick too
        self.sock = sock
        self.location, self.region, self.key = reply.fields
        self.connected.set()
        print(f"[WM_WS_M] authenticated with Central: {self.location}, region {self.region}, "
              f"key {fingerprint(self.key)}")
        if self.healthy is not None:  # Central starts us as LEAK: send our real health
            self.health_changed.set()

    # Zamyka zerwane połączenie; następny obrót pętli run() połączy się od nowa.
    def _drop(self) -> None:
        self.connected.clear()
        if self.sock:
            self.sock.close()
        self.sock = None

    # Wywoływana przez wątek silnika: zapamiętuje nowy stan i budzi wątek Central.
    # Przypisanie bool jest w Pythonie atomowe, a Event jest bezpieczny wątkowo.
    def report_health(self, healthy: bool) -> None:
        self.healthy = healthy
        self.health_changed.set()

    # Wątek Central. Czeka max 2 s na zmianę zdrowia: jeśli przyszła -> wysyła
    # RECOVERED albo LEAK, jeśli nie -> PING (heartbeat). Najpierw clear(), potem odczyt
    # `healthy`, więc zmiana w międzyczasie nie zginie (zdarzenie znowu będzie ustawione).
    # Błąd połączenia -> _drop() i ponowne connect(), które samo odeśle aktualny stan.
    # Wiadomości są szyfrowane kluczem stacji (od M10); odpowiedź, której nie da się
    # odszyfrować -> komunikat "Unintelligible messages", połączenie zostaje.
    def run(self) -> None:
        """Runs in its own thread: the only user of the socket to Central."""
        while True:
            if self.sock is None:
                self.connect()
            if self.health_changed.wait(PING_INTERVAL):
                self.health_changed.clear()
                op = OpCode.RECOVERED if self.healthy else OpCode.LEAK
            else:
                op = OpCode.PING
            try:
                assert self.sock is not None
                send(self.sock, Message(op, [self.ws_id]), self.key)
                reply = recv(self.sock, self.key)
            except Unintelligible:
                print("[WM_WS_M] Unintelligible messages with WM_Central "
                      "(its answer can't be decrypted with our key)")
                continue
            except (OSError, ValueError) as e:
                print(f"[WM_WS_M] lost connection to WM_Central ({e}), reconnecting")
                self._drop()
                continue
            if reply.fields == [KEYS_REVOKED]:  # the admin revoked our key (M12)
                print(f"[WM_WS_M] *** KEYS REVOKED by WM_Central *** station {self.ws_id} is "
                      "OUT OF SERVICE: choose 'a' to authenticate again")
                self.key = ""
                self.may_connect.clear()  # connect() waits for the menu "a"
                self._drop()
            elif reply.op != OpCode.OK:
                print(f"[WM_WS_M] Central did not accept {op}: {reply.fields}")

    # Menu "a": po unieważnieniu kluczy pozwala wątkowi Central na nowy AUTH.
    def authenticate_again(self) -> str:
        if self.may_connect.is_set():
            return "not revoked: the connection to Central is handled automatically"
        self.may_connect.set()
        return "authenticating with WM_Central again (new key)"


# Pilnuje, żeby do stacji był podłączony najwyżej JEDEN silnik naraz. Wątki silników
# sprawdzają i zajmują miejsce w jednym kroku pod blokadą (jak reserve() w Central).
class EngineSlot:
    """Only one engine may be connected to a station's monitor at a time."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.addr: tuple | None = None  # the connected engine's address

    # True, jeśli miejsce było wolne i teraz należy do silnika spod `addr`.
    def take(self, addr: tuple) -> bool:
        with self._lock:
            if self.addr is not None:
                return False
            self.addr = addr
            return True

    def release(self) -> None:
        with self._lock:
            self.addr = None


# Jedno sprawdzenie zdrowia: HEALTH#UP albo HEALTH#DOWN do silnika (czy mamy teraz
# połączenie z Central – stan, nie zdarzenie, więc silnik zawsze zna aktualny);
# True gdy odpowie OK, False gdy KO. Brak odpowiedzi w 3 s -> TimeoutError.
def check_engine(conn: socket.socket, central: CentralLink) -> bool:
    """Ask the engine "are you OK?", telling it whether Central is reachable.
    True if it answers OK, False if KO."""
    status = CENTRAL_UP if central.connected.is_set() else CENTRAL_DOWN
    send(conn, Message(OpCode.HEALTH, [status]))
    reply = recv(conn)
    return reply.op == OpCode.OK


# Reaguje tylko na ZMIANĘ zdrowia (stary stan w central.healthy), żeby nie zasypywać
# Central co sekundę tą samą wiadomością.
def update_health(new: bool, central: CentralLink) -> None:
    """Act only when the health CHANGES. None = no engine seen yet."""
    old = central.healthy
    if new and old is not True:  # first OK ever, or OK after a fault
        print("[WM_WS_M] engine OK" if old is None else "[WM_WS_M] RECOVERED: engine OK again")
        central.report_health(True)  # Central marks us AVAILABLE
    elif not new and old is not False:
        print("[WM_WS_M] LEAK detected!")
        central.report_health(False)


# Rozmowa z podłączonym silnikiem: IDENTIFY#<ws_id>#<lokalizacja>#<region>#<klucz> (silnik
# dowiaduje się, kim jest, i dostaje klucz stacji od Central) – na początku i ponownie
# za każdym razem, gdy Central da nowy klucz (po revoke i menu "a"), potem co 1 s check_engine (z informacją o Central)
# + update_health. Gdy silnik się rozłączy albo przestanie odpowiadać, zgłasza LEAK i wraca.
def watch_engine(conn: socket.socket, central: CentralLink) -> None:
    """Tell the engine who it is (again whenever the key changes), then health-check it
    every second until its connection breaks."""
    sent_key = ""  # the key the engine has from us
    try:
        while True:
            if central.key and central.key != sent_key:  # first time, or a new key
                send(conn, Message(OpCode.IDENTIFY,
                                   [central.ws_id, central.location, central.region,
                                    central.key]))
                recv(conn)  # the engine's OK
                sent_key = central.key
            update_health(check_engine(conn, central), central)
            time.sleep(HEALTH_INTERVAL)
    except (ConnectionError, TimeoutError, ValueError) as e:
        print(f"[WM_WS_M] engine not responding correctly ({e})")
        update_health(False, central)


# Ciało wątku jednego połączenia silnika. Jeśli inny silnik już jest podłączony,
# odsyła mu KO i zamyka połączenie. Blok finally zawsze zwalnia miejsce, więc
# zrestartowany silnik może się podłączyć ponownie.
def handle_engine(conn: socket.socket, addr: tuple, slot: EngineSlot,
                  central: CentralLink) -> None:
    """Runs in its own thread for the whole life of one engine connection."""
    with conn:
        if not slot.take(addr):
            print(f"[WM_WS_M] refused engine from {addr}: engine {slot.addr} is connected")
            try:
                send(conn, Message(OpCode.KO, ["another engine is connected"]))
            except (OSError, ValueError):
                pass  # it may already be gone; we close the connection anyway
            return
        try:
            print(f"[WM_WS_M] engine connected from {addr}")
            watch_engine(conn, central)
        finally:
            slot.release()


# Menu "r": lokalizacja i region z argumentów (--location/--region albo WM_LOCATION/
# WM_REGION); jeśli ich nie podano, pytamy na klawiaturze. Potem PUT do Registry.
def register(registry: RegistryClient, location: str | None, region: str | None) -> None:
    if not location:
        location = input("[WM_WS_M] location (city): ").strip()
    if not region:
        region = input(f"[WM_WS_M] region ({'/'.join(REGIONS)}): ").strip().upper()
    print(f"[WM_WS_M] {registry.register(location, region)}")


# Wątek menu z klawiatury: r = rejestracja, d = wyrejestrowanie, s = status. Błąd
# Registry (np. wyłączony) tylko wypisujemy – monitor działa dalej. Bez terminala
# (kontener bez -it) input() rzuca EOFError i wątek po prostu się kończy.
def keyboard_loop(central: CentralLink, slot: EngineSlot, registry: RegistryClient,
                  location: str | None, region: str | None) -> None:
    """Runs in its own thread: the monitor's local menu."""
    while True:
        print(MENU)  # before every command: the options are always in sight
        try:
            choice = input("[WM_WS_M] > ").strip().lower()
            if choice == "r":
                register(registry, location, region)
            elif choice == "a":
                print(f"[WM_WS_M] {central.authenticate_again()}")
            elif choice == "d":
                print(f"[WM_WS_M] {registry.unregister()}")
            elif choice == "s":
                health = {None: "unknown", True: "OK", False: "KO (LEAK)"}[central.healthy]
                where = f" ({central.location}, {central.region})" if central.location else ""
                print(f"[WM_WS_M] station {central.ws_id}{where}: Central "
                      f"{'connected' if central.connected.is_set() else 'NOT reachable'}, "
                      f"engine {slot.addr or 'not connected'}, health {health}")
                print(f"[WM_WS_M] {registry.status()}")
            elif choice:
                print(f"[WM_WS_M] unknown command: {choice}")
        except RegistryError as e:
            print(f"[WM_WS_M] {e}")
        except EOFError:
            return


# Start monitora: argumenty (port dla silnika, adres Central, ID stacji; Registry
# i dane rejestracji – domyślnie ze zmiennych środowiskowych), wątek menu, pierwsze
# połączenie z Central (czeka na rejestrację – token z pliku albo menu "r" – i na to,
# aż Central wstanie), wątek Central, a wątek główny przyjmuje silniki – każdy
# w nowym wątku (jak server.serve w Central).
def run() -> None:
    env = os.environ.get
    parser = argparse.ArgumentParser(prog="WM_WS_M")
    parser.add_argument("port", type=int, help="port of the socket server for WM_WS_E")
    parser.add_argument("central", type=host_port, help="WM_Central HOST:PORT")
    parser.add_argument("ws_id", help="ID of this watering station")
    parser.add_argument("--registry", default=env("WM_REGISTRY_URL", "https://localhost:8443"),
                        help="WM_Registry URL (default: $WM_REGISTRY_URL)")
    parser.add_argument("--registry-key", default=env("WM_REGISTRY_KEY"),
                        help="secret for the X-Registry-Key header (default: $WM_REGISTRY_KEY)")
    parser.add_argument("--ca", default=env("WM_TLS_CA"),
                        help="certificate file to trust for WM_Registry and WM_Central, "
                             "e.g. certs/cert.pem (default: $WM_TLS_CA)")
    parser.add_argument("--location", default=env("WM_LOCATION"),
                        help="city of the station, for registration (default: $WM_LOCATION)")
    parser.add_argument("--region", type=str.upper, choices=REGIONS, default=env("WM_REGION"),
                        help="region of the station, for registration (default: $WM_REGION)")
    args = parser.parse_args()
    if not args.registry_key:
        parser.error("no Registry key: pass --registry-key or set WM_REGISTRY_KEY")

    registry = RegistryClient(args.registry, args.registry_key, args.ca, args.ws_id)
    central = CentralLink(args.central, args.ws_id, registry, args.ca)
    slot = EngineSlot()
    threading.Thread(target=keyboard_loop,
                     args=(central, slot, registry, args.location, args.region),
                     daemon=True).start()

    central.connect()  # waits for a registration and until Central accepts us
    threading.Thread(target=central.run, daemon=True).start()

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("0.0.0.0", args.port))
    server.listen()
    print(f"[WM_WS_M] station {args.ws_id}: waiting for engines on port {args.port}")

    while True:
        conn, addr = server.accept()
        conn.settimeout(HEALTH_TIMEOUT)
        threading.Thread(
            target=handle_engine, args=(conn, addr, slot, central), daemon=True
        ).start()


# Funkcja uruchamiana komendą WM_WS_M; Ctrl+C kończy program z komunikatem.
def main() -> None:
    try:
        run()
    except KeyboardInterrupt:
        print("[WM_WS_M] stopped (Ctrl+C)")
