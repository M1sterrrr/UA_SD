# Log audytowy Central (Release 2). Każde ważne zdarzenie (uwierzytelnienie stacji,
# awaria, prośba o podlewanie i werdykt, koniec podlewania, komendy administratora)
# trafia w trzy miejsca naraz:
#   1) tabela `audit` w bazie (db.add_audit) – stąd dane weźmie później API_Central/Front,
#   2) plik audit.log – jedna linia JSON na zdarzenie (łatwo przejrzeć `cat`/`tail -f`),
#   3) terminal Central – linia "[WM_Central] AUDIT ...".
# Każde zdarzenie ma: datę i czas, kto (stacja / operator / admin), IP, akcję i opis.
"""CENTRAL's audit log: date/time, who, IP, action and details of every relevant event."""
import json
import os
import threading
import time

from wm_central import db

# Plik leży obok bazy (w Dockerze: /data na wolumenie, więc przetrwa restart kontenera).
LOG_PATH = os.environ.get(
    "WM_AUDIT_LOG", os.path.join(os.path.dirname(db.DB_PATH), "audit.log")
)
UNKNOWN_IP = "-"  # e.g. messages that came over Kafka without an "ip" field

# Wiele wątków (monitory, Kafka, admin) pisze do jednego pliku: blokada pilnuje,
# żeby linie się nie przeplatały.
_file_lock = threading.Lock()


# Zapisuje jedno zdarzenie. `who` = ID stacji, operatora albo "admin"; `ip` = skąd
# przyszło; `action` = krótka nazwa (AUTH_OK, IRRIGATION_DENIED, ...); `details` = opis.
# Własne połączenie z bazą przy każdym wywołaniu: event() jest wołane z różnych wątków,
# a obiektów sqlite3 nie wolno dzielić między wątkami.
def event(who: str, ip: str, action: str, details: str = "") -> None:
    """Record one event in the DB, in audit.log and on the terminal."""
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    conn = db.connect()
    try:
        db.add_audit(conn, now, who, ip, action, details)
    finally:
        conn.close()
    line = json.dumps({"time": now, "who": who, "ip": ip, "action": action,
                       "details": details})
    with _file_lock, open(LOG_PATH, "a", encoding="utf-8") as f:
        f.write(line + "\n")
    print(f"[WM_Central] AUDIT {now} {who} ({ip}) {action}: {details}")
