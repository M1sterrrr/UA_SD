# Stan "na żywo" wszystkich stacji, trzymany w pamięci Central. Jedna StationTable jest
# dzielona przez WSZYSTKIE wątki (serwer gniazd, Kafka, admin, dashboard), dlatego każdy
# dostęp idzie przez blokadę (self._lock) – inaczej np. dwie prośby naraz mogłyby
# zarezerwować tę samą stację.
"""CENTRAL's live view of every station, shared by all threads."""
import sqlite3
import threading
from dataclasses import dataclass, field

from wm_common.crypto import fingerprint
from wm_common.states import WSState


# Dane jednej stacji: stałe (id, lokalizacja, region) i zmienne (stan, bieżąca prośba, przepływ,
# objętość, flaga blokady, klucz symetryczny). blocked to rozkaz Central, niezależny od zdrowia stacji:
# zablokowana stacja po naprawie pokazuje OUT_OF_SERVICE, a nie AVAILABLE. Tak samo revoked
# (Release 2): stacja z unieważnionym kluczem, dopóki jej monitor nie uwierzytelni się na nowo.
# I weather_alert (M15): WM_W zgłosił mróz/deszcz – OUT_OF_SERVICE, dopóki alert trwa.
@dataclass
class Station:
    id: str
    location: str
    region: str
    state: WSState = WSState.DISCONNECTED
    request_id: str | None = None   # the irrigation it is serving (WATERING only)
    operator_id: str | None = None
    flow: float = 0.0               # L/min, latest telemetry
    volume: float = 0.0             # L since the irrigation started
    blocked: bool = False           # Central's order "out of service" (not a health state)
    key: str | None = None          # Release 2: its symmetric key (db.ws_keys), after AUTH
    key_created: str | None = None  # when Central issued that key
    revoked: bool = False           # the admin revoked its key: OUT_OF_SERVICE until a new AUTH
    elapsed: int = 0                # s of the current irrigation, latest telemetry
    # "Unintelligible messages" per channel ("Kafka", "socket"): each one is set and
    # cleared by its own channel, so a good socket can't hide a bad Kafka key
    errors: dict[str, str] = field(default_factory=dict)
    weather_alert: bool = False     # WM_W: frost or rain, no irrigation until it's over
    weather: str | None = None      # e.g. "Oslo: -3.5 °C, snow" (latest report from WM_W)
    weather_error: str | None = None  # WM_W couldn't get the weather (OpenWeather down)


# Stan zdrowej, wolnej stacji: OUT_OF_SERVICE, gdy Central ją wyłączył (blokada,
# unieważniony klucz albo alert pogodowy), inaczej AVAILABLE. Wołana pod blokadą tabeli.
def healthy_state(station: Station) -> WSState:
    if station.blocked or station.revoked or station.weather_alert:
        return WSState.OUT_OF_SERVICE
    return WSState.AVAILABLE


# Komunikat o niedostępnej stacji (tekst z guía R2): odmowa podlewania (reserve) i karta
# stacji na dashboardzie Central i na Froncie (details -> "error"). None = stacja dostępna.
def unavailable(station: Station) -> str | None:
    if station.state == WSState.OUT_OF_SERVICE:
        return f"{station.id} not available. WS out of service."
    if station.state == WSState.DISCONNECTED:
        return f"{station.id} not available. WS disconnected."
    return None


# Bezpieczna wątkowo tabela stacji. Metody zwracają powód odmowy (str) albo None/True.
# print_table() jest wołane PO wyjściu z bloku `with self._lock`, bo samo bierze blokadę,
# a threading.Lock nie jest wielowejściowy (drugie acquire w tym samym wątku = zakleszczenie).
#
# Reguła stanu zdrowej stacji: AVAILABLE, chyba że jest zablokowana (blocked), ma
# unieważniony klucz (revoked) albo alert pogodowy (weather_alert) – wtedy OUT_OF_SERVICE
# (funkcja healthy_state).
class StationTable:
    """Thread-safe table of stations. Every access goes through the lock."""

    # Buduje tabelę z wierszy bazy (db.list_credentials) i kluczy stacji (db.list_keys);
    # na starcie każda stacja jest DISCONNECTED, dopóki jej monitor się nie połączy.
    def __init__(self, rows: list[sqlite3.Row], keys: dict[str, sqlite3.Row]) -> None:
        self._lock = threading.Lock()
        # PDF step 1: known from the DB, but DISCONNECTED until they connect
        self._stations = {r["id"]: Station(r["id"], r["location"], r["region"]) for r in rows}
        for station in self._stations.values():
            if station.id in keys:
                station.key = keys[station.id]["key"]
                station.key_created = keys[station.id]["created"]

    # Wołana przez server.handle_monitor po udanym AUTH. Stacja startuje jako LEAK
    # (silnik jeszcze nie potwierdził zdrowia); monitor potem wyśle RECOVERED -> AVAILABLE.
    # False, gdy stacja ma już połączony monitor. Blokada (blocked) przetrwa ponowne połączenie.
    # Stacja z unieważnionym kluczem (revoked, OUT_OF_SERVICE bez monitora) może się połączyć:
    # nowy AUTH = nowy klucz, więc revoked znika.
    # `key` = wiersz db.ws_keys tej stacji (klucz + data wydania).
    def connect(self, ws_id: str, location: str, region: str, key: sqlite3.Row) -> bool:
        """Mark a station as connected. False if it is already connected.
        It starts as LEAK: its engine has not answered yet. The monitor sends
        RECOVERED once the engine's first health check is OK."""
        with self._lock:
            current = self._stations.get(ws_id)
            if (current is not None and current.state != WSState.DISCONNECTED
                    and not current.revoked):
                return False
            # a block and the weather survive reconnects
            station = Station(ws_id, location, region, WSState.LEAK, key=key["key"],
                              key_created=key["created"])
            if current is not None:
                station.blocked = current.blocked
                station.weather_alert = current.weather_alert
                station.weather = current.weather
                station.weather_error = current.weather_error
            self._stations[ws_id] = station
        self.print_table()
        return True

    # Sprawdza i rezerwuje stację w JEDNYM kroku pod blokadą (AVAILABLE -> WATERING),
    # więc dwie prośby naraz nie dostaną tej samej stacji. Stacja musi leżeć w regionie
    # proszącego i nie mieć błędu klucza (Release 2: nie odczytałaby START-u). Wołana z kafka_handler.handle_request. Zwraca powód odmowy albo None.
    def reserve(self, ws_id: str, request_id: str, operator_id: str,
                region: str) -> str | None:
        """Check AND claim in one locked step: AVAILABLE -> WATERING.
        Returns why the station can't be used, or None if it is now ours."""
        with self._lock:
            station = self._stations.get(ws_id)
            if station is None:
                return "unknown station"
            if station.region != region:
                return f"station is in region {station.region}, not {region}"
            if station.state != WSState.AVAILABLE:
                if station.weather_alert and station.state == WSState.OUT_OF_SERVICE:
                    return f"{unavailable(station)} (weather alert: {station.weather})"
                return unavailable(station) or f"station is {station.state}"
            if station.errors:  # it could not read our START (or we its telemetry)
                return "Unintelligible messages with the station (key mismatch)"
            station.state = WSState.WATERING
            station.request_id = request_id
            station.operator_id = operator_id
            station.flow = station.volume = 0.0
            station.elapsed = 0
        self.print_table()
        return None

    # Zapisuje najnowszy przepływ i objętość (TELEMETRY od silnika, przez
    # kafka_handler.handle_telemetry). Ignoruje spóźnione wiadomości z innej prośby.
    def set_telemetry(self, ws_id: str, request_id: str, flow: float, volume: float,
                      elapsed: int) -> bool:
        """Store the latest readings. False if the station isn't watering that request
        (e.g. a late message from an irrigation that already ended)."""
        with self._lock:
            station = self._stations.get(ws_id)
            if station is None or station.request_id != request_id:
                return False
            station.flow, station.volume, station.elapsed = flow, volume, elapsed
            return True

    # Podlewanie, którego tabela nie zna, a które trwa według bazy, wraca do stacji:
    # po restarcie Central (telemetria) albo po restarcie silnika (RESUMED). Stacja
    # AVAILABLE od razu staje się WATERING; stacja LEAK (silnik wstał, ale monitor nie
    # zgłosił jeszcze RECOVERED) tylko zapamiętuje prośbę, a WATERING ustawi set_state.
    # Dzięki temu Central nie da podlewającej stacji drugiego podlewania. True, gdy przejęła.
    def adopt(self, ws_id: str, request_id: str, operator_id: str) -> bool:
        """A still-running irrigation that the table doesn't know: give it back to the
        station. False if the station is busy with something else."""
        with self._lock:
            station = self._stations.get(ws_id)
            if (station is None or station.request_id is not None
                    or station.state not in (WSState.AVAILABLE, WSState.LEAK)):
                return False
            if station.state == WSState.AVAILABLE:
                station.state = WSState.WATERING
            station.request_id = request_id
            station.operator_id = operator_id
        self.print_table()
        return True

    # Awaria (LEAK) w trakcie podlewania: stacja przestaje obsługiwać prośbę. W bazie
    # podlewanie dalej trwa – jeśli silnik wstanie i je wznowi (RESUMED), adopt() je przywróci.
    # Zwraca (request_id, operator_id) przerwanego podlewania albo None.
    def interrupt(self, ws_id: str) -> tuple[str, str] | None:
        """The station failed while watering: detach the irrigation from it."""
        with self._lock:
            station = self._stations.get(ws_id)
            if station is None or station.request_id is None or station.operator_id is None:
                return None
            interrupted = (station.request_id, station.operator_id)
            station.request_id = station.operator_id = None
            station.flow = 0.0
        self.print_table()
        return interrupted

    # Koniec podlewania (FINISHED, przez kafka_handler.handle_finished):
    # WATERING -> AVAILABLE, albo -> LEAK, gdy powodem była awaria.
    def finish(self, ws_id: str, request_id: str, leaked: bool) -> bool:
        """The irrigation `request_id` ended: WATERING -> AVAILABLE, or -> LEAK if it
        ended because of a fault. False if the station wasn't serving that request."""
        with self._lock:
            station = self._stations.get(ws_id)
            if station is None or station.request_id != request_id:
                return False
            if station.state == WSState.WATERING:  # a LEAK meanwhile stays a LEAK
                station.state = WSState.LEAK if leaked else healthy_state(station)
            station.request_id = station.operator_id = None
            station.flow = 0.0
        self.print_table()
        return True

    # Ustawia stan wprost: LEAK/RECOVERED od monitora (server.handle_report) oraz
    # DISCONNECTED po zerwaniu połączenia (server.handle_monitor). Stacja z unieważnionym
    # kluczem po rozłączeniu zostaje OUT_OF_SERVICE (to Central ją wyłączył). Zwraca poprzedni stan,
    # żeby handle_report wiedział, czy awaria wydarzyła się w trakcie podlewania.
    def set_state(self, ws_id: str, state: WSState) -> WSState:
        """Change a station's state. Returns the state it had before.
        A blocked station that becomes healthy shows OUT_OF_SERVICE, not AVAILABLE."""
        with self._lock:
            station = self._stations[ws_id]
            if state == WSState.AVAILABLE and station.request_id is not None:
                state = WSState.WATERING  # healthy again with an adopted irrigation
            elif state == WSState.AVAILABLE or (state == WSState.DISCONNECTED
                                                and station.revoked):
                state = healthy_state(station)  # OUT_OF_SERVICE if blocked / revoked
            previous, station.state = station.state, state
        self.print_table()
        return previous

    # Rozkaz "wyłącz z użytku" z admin.block. Niepołączonej stacji nie da się zablokować.
    def block(self, ws_id: str) -> str | None:
        """Central's "out of service" order. Returns why it can't be done, or None."""
        with self._lock:
            station = self._stations.get(ws_id)
            if station is None:
                return "unknown station"
            if station.state == WSState.DISCONNECTED:
                return "not connected"
            station.blocked = True
            if station.state in (WSState.AVAILABLE, WSState.WATERING):
                station.state = WSState.OUT_OF_SERVICE  # a LEAK stays LEAK (more urgent)
        self.print_table()
        return None

    # Cofnięcie blokady z admin.activate: OUT_OF_SERVICE -> AVAILABLE (albo dalej
    # OUT_OF_SERVICE, gdy trwa alert pogodowy – healthy_state).
    def activate(self, ws_id: str) -> str | None:
        """Undo a block. Returns why it can't be done, or None."""
        with self._lock:
            station = self._stations.get(ws_id)
            if station is None:
                return "unknown station"
            if station.state == WSState.DISCONNECTED:
                return "not connected"
            if station.revoked:  # only a new AUTH (with a new key) brings it back
                return "keys revoked: the monitor must authenticate again (menu 'a')"
            station.blocked = False
            if station.state == WSState.OUT_OF_SERVICE:
                station.state = healthy_state(station)
        self.print_table()
        return None

    # Unieważnienie klucza (admin.revoke): stacja zapomina klucz, dostaje flagę revoked
    # i – jeśli była wolna albo podlewała – przechodzi w OUT_OF_SERVICE. Trwające podlewanie
    # odpina (silnik bez klucza nie wyśle już FINISHED, więc kończy je admin.revoke) i zwraca
    # jego (request_id, operator_id, objętość, sekundy) albo None.
    def revoke(self, ws_id: str) -> tuple[str, str, float, int] | None:
        with self._lock:
            station = self._stations[ws_id]
            station.revoked = True
            station.key = station.key_created = None
            station.errors.clear()  # no key, nothing to (mis)understand any more
            interrupted = None
            if station.request_id is not None and station.operator_id is not None:
                interrupted = (station.request_id, station.operator_id, station.volume,
                               station.elapsed)
                station.request_id = station.operator_id = None
                station.flow = 0.0
            if station.state in (WSState.AVAILABLE, WSState.WATERING):
                station.state = WSState.OUT_OF_SERVICE
        self.print_table()
        return interrupted

    # Pogoda stacji od WM_W (kafka_handler.handle_weather, Release 2). Alert: wolna stacja
    # (AVAILABLE) od razu OUT_OF_SERVICE; podlewająca kończy normalnie, a finish() da
    # OUT_OF_SERVICE (healthy_state). Koniec alertu: OUT_OF_SERVICE -> healthy_state, czyli
    # AVAILABLE, chyba że stacja jest też zablokowana / bez klucza. Awaria (LEAK) i
    # DISCONNECTED zostają – pogoda nie naprawia stacji. Zwraca (czy zmienił się alert,
    # czy zmienił się błąd WM_W) albo None dla nieznanej stacji.
    def set_weather(self, ws_id: str, alert: bool, weather: str | None,
                    error: str | None) -> tuple[bool, bool] | None:
        with self._lock:
            station = self._stations.get(ws_id)
            if station is None:
                return None
            alert_changed = station.weather_alert != alert
            error_changed = station.weather_error != error
            station.weather_alert, station.weather_error = alert, error
            if weather is not None or not alert:  # an error report keeps the last weather
                station.weather = weather
            if alert_changed and station.state in (WSState.AVAILABLE,
                                                   WSState.OUT_OF_SERVICE):
                station.state = healthy_state(station)
        if alert_changed or error_changed:
            self.print_table()
        return alert_changed, error_changed

    # Region stacji albo None, gdy jej nie znamy. Używa go admin.start (prośba Central
    # niesie region stacji, której dotyczy).
    def region_of(self, ws_id: str) -> str | None:
        with self._lock:
            station = self._stations.get(ws_id)
            return station.region if station else None

    # Klucz stacji albo None (nieznana stacja / bez klucza). Central szyfruje nim
    # komendy (wm.ws.commands) i odszyfrowuje zdarzenia stacji (wm.ws.events).
    def key_of(self, ws_id: str) -> str | None:
        with self._lock:
            station = self._stations.get(ws_id)
            return station.key if station else None

    # Ustawia (tekst) albo kasuje (None) błąd stacji na kanale `channel` ("Kafka" albo
    # "socket"). True tylko przy ZMIANIE, żeby błąd został wypisany i zapisany w audycie
    # raz, a nie przy każdej wiadomości.
    def set_error(self, ws_id: str, channel: str, error: str | None) -> bool:
        with self._lock:
            station = self._stations.get(ws_id)
            if station is None or station.errors.get(channel) == error:
                return False
            if error is None:
                del station.errors[channel]
            else:
                station.errors[channel] = error
        self.print_table()
        return True

    # Posortowane ID wszystkich stacji – admin.run_command używa ich dla celu "all".
    def ids(self) -> list[str]:
        with self._lock:
            return sorted(self._stations)

    # Publiczne dane stacji (id, lokalizacja, region, stan) do wiadomości STATIONS, którą
    # kafka_handler.broadcast_stations wysyła operatorom (komenda "list" w FO).
    def snapshot(self) -> list[dict]:
        """A copy of every station's public info, safe to send to other apps."""
        with self._lock:
            return [{"id": s.id, "location": s.location, "region": s.region, "state": s.state}
                    for s in sorted(self._stations.values(), key=lambda s: s.id)]

    # Pełne dane stacji (z operatorem, przepływem, objętością) dla dashboardu
    # (GET /api/state w dashboard.py). Samego klucza NIE wysyłamy – tylko datę wydania
    # i odcisk (crypto.fingerprint), żeby było widać, że każda stacja ma inny.
    def details(self) -> list[dict]:
        """Everything about every station, for Central's own dashboard and the
        state snapshot. Only the key's fingerprint, never the key itself."""
        with self._lock:
            return [{"id": s.id, "location": s.location, "region": s.region, "state": s.state,
                     "operator_id": s.operator_id, "request_id": s.request_id,
                     "flow": s.flow, "volume": s.volume, "elapsed": s.elapsed,
                     "key": (f"issued {s.key_created} ({fingerprint(s.key)})" if s.key
                             else "REVOKED" if s.revoked else "none"),
                     "error": "; ".join(e for e in [*s.errors.values(), unavailable(s)] if e)
                              or None,
                     "weather_alert": s.weather_alert, "weather": s.weather,
                     "weather_error": s.weather_error}
                    for s in sorted(self._stations.values(), key=lambda s: s.id)]

    # Wypisuje tabelę stacji w terminalu Central – wołana po każdej zmianie stanu.
    def print_table(self) -> None:
        with self._lock:
            lines = [f"[WM_Central]   {s.id:<5} {s.region:<7} {s.state:<15} "
                     f"key {fingerprint(s.key) if s.key else 'REVOKED' if s.revoked else '-':<8}  "
                     f"{s.location}"
                     + (f"  [request {s.request_id} by {s.operator_id}]"
                        if s.state == WSState.WATERING else "")
                     + "".join(f"  !! {e}" for e in s.errors.values())
                     + (f"  WEATHER ALERT ({s.weather})" if s.weather_alert else "")
                     for s in sorted(self._stations.values(), key=lambda s: s.id)]
        print("\n".join(["[WM_Central] stations:", *lines]))
