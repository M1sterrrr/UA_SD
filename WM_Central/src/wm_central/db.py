# Trwałe dane Central w SQLite: poświadczenia stacji (credentials – kopia tego, co
# potwierdził WM_Registry; Release 2: stacji NIE wpisujemy już ręcznie, rejestrują się same
# w Registry), operatorów (id, nazwa, region), podlewań (każde zatwierdzone podlewanie i jego wynik – przetrwa
# restart Central, więc spóźniony FINISHED wciąż trafi do operatora) i log audytowy
# (Release 2: kto, kiedy, z jakiego IP i co zrobił – zapisuje go audit.py).
# Tylko Central korzysta z bazy. Ścieżkę pliku zmienia zmienna WM_DB_PATH (w Dockerze:
# /data/wm_central.db na wolumenie). Stan "na żywo" (WATERING, LEAK, ...) NIE jest
# w bazie – trzyma go w pamięci StationTable (stations.py).
"""CENTRAL's persistent data (SQLite). Only WM_Central touches this database."""
import os
import sqlite3

from wm_common.crypto import new_key

DB_PATH = os.environ.get("WM_DB_PATH", "wm_central.db")

SCHEMA = """
CREATE TABLE IF NOT EXISTS credentials (  -- Release 2: cache of tokens WM_Registry confirmed
    id         TEXT PRIMARY KEY,   -- station ID
    location   TEXT NOT NULL,      -- from its registration
    region     TEXT NOT NULL,      -- one of wm_common.regions.REGIONS
    token_hash TEXT NOT NULL,      -- sha256 of the token (never the token itself)
    expires    REAL NOT NULL,      -- unix time when the token stops being valid
    verified   TEXT NOT NULL       -- when WM_Registry last confirmed it
);
CREATE TABLE IF NOT EXISTS ws_keys (      -- Release 2: each station's own symmetric key
    ws_id   TEXT PRIMARY KEY,   -- station ID
    key     TEXT NOT NULL,      -- Fernet key (wm_common.crypto.new_key)
    created TEXT NOT NULL       -- when Central issued it
);
CREATE TABLE IF NOT EXISTS operators (
    id     TEXT PRIMARY KEY,
    name   TEXT NOT NULL,
    region TEXT NOT NULL        -- an operator only works in their own region
);
CREATE TABLE IF NOT EXISTS irrigations (
    request_id  TEXT PRIMARY KEY,
    ws_id       TEXT NOT NULL,
    operator_id TEXT NOT NULL,
    duration    INTEGER NOT NULL,   -- seconds requested
    started     TEXT NOT NULL,      -- when Central authorized it
    reason      TEXT,               -- NULL while running; then TIME_LIMIT, STOPPED, ...
    volume      REAL,               -- litres, once finished
    finished    TEXT
);
CREATE TABLE IF NOT EXISTS audit (         -- Release 2: who did what, when and from where
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    time    TEXT NOT NULL,      -- local date and time of the event
    who     TEXT NOT NULL,      -- station, operator or "admin"
    ip      TEXT NOT NULL,      -- where it came from ("-" when unknown, e.g. over Kafka)
    action  TEXT NOT NULL,      -- AUTH_OK, IRRIGATION_DENIED, BLOCK, ...
    details TEXT NOT NULL       -- free text: the parameters, the reason, ...
);
"""


# Otwiera (lub tworzy) plik bazy i tworzy tabele, jeśli ich nie ma. CREATE TABLE IF NOT
# EXISTS nie zmienia istniejącej tabeli, więc baza sprzed regionów (operatorzy bez kolumny
# region) kończy program czytelnym komunikatem zamiast dziwnego błędu później. (Stara
# tabela `stations` z Release 1 może zostać w pliku – nikt jej już nie używa.) Każdy wątek otwiera
# własne połączenie (obiektów sqlite3 nie wolno dzielić między wątkami): run()
# w __init__.py, server.authenticate, kafka_handler.consume, seed.main.
def connect(path: str = DB_PATH) -> sqlite3.Connection:
    """Open (or create) the database file and make sure the tables exist."""
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row  # rows behave like dicts: row["location"]
    conn.executescript(SCHEMA)
    columns = [row["name"] for row in conn.execute("PRAGMA table_info(operators)")]
    if "region" not in columns:
        raise SystemExit(f"[WM_Central] {path} is an old database without regions: "
                         "delete it (docker compose down -v) and start again")
    return conn


# Dodaje operatora (INSERT). Powtórzone ID -> sqlite3.IntegrityError. Używana przez seed.py.
def add_operator(conn: sqlite3.Connection, op_id: str, name: str, region: str) -> None:
    with conn:  # transaction: commit on success, rollback on error
        conn.execute("INSERT INTO operators (id, name, region) VALUES (?, ?, ?)",
                     (op_id, name, region))


# Zapamiętuje stację, którą WM_Registry właśnie potwierdził (nadpisuje starszy wpis).
# Wołana z registry.verify() po każdym udanym POST /auth.
def save_credentials(conn: sqlite3.Connection, ws_id: str, location: str, region: str,
                     token_hash: str, expires: float) -> None:
    with conn:
        conn.execute("INSERT OR REPLACE INTO credentials "
                     "(id, location, region, token_hash, expires, verified) "
                     "VALUES (?, ?, ?, ?, ?, datetime('now', 'localtime'))",
                     (ws_id, location, region, token_hash, expires))


# Wiersz poświadczeń stacji albo None. registry.verify() używa go, gdy Registry nie odpowiada.
def get_credentials(conn: sqlite3.Connection, ws_id: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM credentials WHERE id = ?", (ws_id,)).fetchone()


# Usuwa poświadczenia – Registry powiedział, że stacja nie jest zarejestrowana albo token
# jest zły, więc stara kopia nie może jej już wpuścić, nawet gdy Registry padnie.
def delete_credentials(conn: sqlite3.Connection, ws_id: str) -> None:
    with conn:
        conn.execute("DELETE FROM credentials WHERE id = ?", (ws_id,))


# Klucz symetryczny stacji: istniejący albo – gdy stacja jeszcze go nie ma – nowy, losowy
# (crypto.new_key) i od razu zapisany. Wołana z server.handle_monitor po udanym AUTH,
# więc ponowne połączenie (restart monitora, Central) daje TEN SAM klucz. Zwraca wiersz
# (ws_id, key, created). Klucz znika dopiero przy unieważnieniu (revoke, M12).
def station_key(conn: sqlite3.Connection, ws_id: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM ws_keys WHERE ws_id = ?", (ws_id,)).fetchone()
    if row is None:
        with conn:
            conn.execute("INSERT INTO ws_keys (ws_id, key, created) "
                         "VALUES (?, ?, datetime('now', 'localtime'))", (ws_id, new_key()))
        row = conn.execute("SELECT * FROM ws_keys WHERE ws_id = ?", (ws_id,)).fetchone()
    return row


# Unieważnienie klucza (admin.revoke): następny AUTH stacji dostanie NOWY klucz.
def delete_key(conn: sqlite3.Connection, ws_id: str) -> None:
    with conn:
        conn.execute("DELETE FROM ws_keys WHERE ws_id = ?", (ws_id,))


# Klucze wszystkich stacji: {ws_id: wiersz}. run() wkłada je do StationTable na starcie,
# żeby Central po restarcie od razu umiał odszyfrować zaległe wiadomości stacji
# (np. FINISHED wysłany, gdy Central nie działał), zanim ich monitory się połączą.
def list_keys(conn: sqlite3.Connection) -> dict[str, sqlite3.Row]:
    return {row["ws_id"]: row for row in conn.execute("SELECT * FROM ws_keys")}


# Wiersz operatora albo None. kafka_handler.check_request sprawdza nią, czy prośba
# pochodzi od znanego operatora.
def get_operator(conn: sqlite3.Connection, op_id: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM operators WHERE id = ?", (op_id,)).fetchone()


# Wszystkie znane stacje (kiedyś potwierdzone przez Registry) posortowane po ID. run()
# buduje z nich StationTable: po restarcie Central widać je od razu jako DISCONNECTED.
def list_credentials(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute("SELECT * FROM credentials ORDER BY id").fetchall()


# Wszyscy operatorzy posortowani po ID – do snapshotu stanu dla API_Central.
def list_operators(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute("SELECT * FROM operators ORDER BY id").fetchall()


# Czy w bazie są operatorzy? Pusta tabela = świeża baza -> run() woła seed.
def has_operators(conn: sqlite3.Connection) -> bool:
    return conn.execute("SELECT 1 FROM operators LIMIT 1").fetchone() is not None


# Zapisuje zatwierdzone podlewanie (jeszcze trwa: reason = NULL).
# Wołana z kafka_handler.handle_request po AUTHORIZED.
def add_irrigation(conn: sqlite3.Connection, request_id: str, ws_id: str,
                   operator_id: str, duration: int) -> None:
    with conn:
        conn.execute("INSERT INTO irrigations (request_id, ws_id, operator_id, duration, "
                     "started) VALUES (?, ?, ?, ?, datetime('now'))",
                     (request_id, ws_id, operator_id, duration))


# Wiersz podlewania albo None (nieznane request_id).
def get_irrigation(conn: sqlite3.Connection, request_id: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM irrigations WHERE request_id = ?",
                        (request_id,)).fetchone()


# Zapisuje wynik podlewania. True tylko wtedy, gdy ono jeszcze trwało (reason IS NULL),
# więc ten sam FINISHED nie zostanie obsłużony dwa razy.
def finish_irrigation(conn: sqlite3.Connection, request_id: str, reason: str,
                      volume: float) -> bool:
    with conn:
        cur = conn.execute("UPDATE irrigations SET reason = ?, volume = ?, "
                           "finished = datetime('now') "
                           "WHERE request_id = ? AND reason IS NULL",
                           (reason, volume, request_id))
    return cur.rowcount == 1


# Dopisuje jedno zdarzenie do logu audytowego. Wołana tylko z audit.event().
def add_audit(conn: sqlite3.Connection, time: str, who: str, ip: str, action: str,
              details: str) -> None:
    with conn:
        conn.execute("INSERT INTO audit (time, who, ip, action, details) "
                     "VALUES (?, ?, ?, ?, ?)", (time, who, ip, action, details))


# Ostatnie `limit` zdarzeń audytu, najnowsze pierwsze (do dashboardu / API_Central).
def list_audit(conn: sqlite3.Connection, limit: int = 50) -> list[sqlite3.Row]:
    return conn.execute("SELECT * FROM audit ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
