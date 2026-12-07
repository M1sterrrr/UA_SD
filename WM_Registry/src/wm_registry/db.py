# Własna baza SQLite modułu WM_Registry (registry.db, ścieżkę zmienia WM_REGISTRY_DB).
# Registry NIE korzysta z bazy Central: na Railway każdy serwis ma osobny dysk, a Central
# pyta Registry przez REST (od M4: POST /auth). Token stacji NIE jest zapisany jawnie –
# tylko jego skrót SHA-256 (kto ukradnie plik bazy, nie podszyje się pod stację).
"""WM_Registry's own database: registered stations and the hash of their token."""
import os
import sqlite3

DB_PATH = os.environ.get("WM_REGISTRY_DB", "registry.db")

SCHEMA = """
CREATE TABLE IF NOT EXISTS stations (
    id         TEXT PRIMARY KEY,   -- WS1, WS2, ...
    location   TEXT NOT NULL,      -- city / place, later used by WM_W for the weather
    region     TEXT NOT NULL,      -- one of wm_common.regions.REGIONS
    token_hash TEXT NOT NULL,      -- sha256 of the token, never the token itself
    expires    REAL NOT NULL,      -- unix time when the token stops being valid
    registered TEXT NOT NULL       -- date and time of the (last) registration
);
"""


# Otwiera (lub tworzy) bazę i tabelę. Każde żądanie HTTP działa w osobnym wątku,
# więc każde otwiera własne połączenie (obiektów sqlite3 nie dzielimy między wątkami).
def connect(path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row  # rows behave like dicts: row["location"]
    conn.executescript(SCHEMA)
    return conn


# Rejestracja albo ponowna rejestracja (nowy token zastępuje stary). Zwraca True, gdy
# stacji wcześniej nie było (odpowiedź 201 Created), False przy nadpisaniu (200 OK).
def save_station(conn: sqlite3.Connection, ws_id: str, location: str, region: str,
                 token_hash: str, expires: float) -> bool:
    with conn:  # transaction: commit on success, rollback on error
        existed = get_station(conn, ws_id) is not None
        conn.execute("INSERT OR REPLACE INTO stations "
                     "(id, location, region, token_hash, expires, registered) "
                     "VALUES (?, ?, ?, ?, ?, datetime('now', 'localtime'))",
                     (ws_id, location, region, token_hash, expires))
    return not existed


# Wiersz stacji albo None.
def get_station(conn: sqlite3.Connection, ws_id: str) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM stations WHERE id = ?", (ws_id,)).fetchone()


# Wszystkie zarejestrowane stacje posortowane po ID.
def list_stations(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute("SELECT * FROM stations ORDER BY id").fetchall()


# Wyrejestrowanie. True, gdy stacja była zarejestrowana.
def delete_station(conn: sqlite3.Connection, ws_id: str) -> bool:
    with conn:
        cur = conn.execute("DELETE FROM stations WHERE id = ?", (ws_id,))
    return cur.rowcount == 1
