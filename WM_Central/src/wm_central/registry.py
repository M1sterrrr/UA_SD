# Central pyta WM_Registry, czy stacja ma ważny token (Release 2). Wołane przy każdym
# AUTH#<ws_id>#<token>#<ip> (server.authenticate). Kanał: HTTPS (urllib.request), ten sam
# klucz X-Registry-Key co monitory i plik certyfikatu, któremu ufamy (WM_TLS_CA).
#
# Odporność na awarię Registry: każdą udaną weryfikację Central zapisuje w swojej
# tabeli `credentials` (lokalizacja, region, SKRÓT tokenu, ważność). Gdy Registry nie
# odpowiada, sprawdzamy token w tej kopii – stacja, która już kiedyś się poprawnie
# zalogowała, wraca do pracy; nowej (nieznanej) stacji nie da się wtedy wpuścić.
# Gdy Registry wyraźnie odmówi (404 / 401), kopię usuwamy.
"""CENTRAL asks WM_Registry whether a station's token is valid, with a local cache."""
import hashlib
import hmac
import json
import os
import time
import urllib.error
import urllib.request

from wm_central import db
from wm_common.crypto import tls_context

REGISTRY_URL = os.environ.get("WM_REGISTRY_URL", "https://localhost:8443").rstrip("/")
REGISTRY_KEY = os.environ.get("WM_REGISTRY_KEY", "")
REGISTRY_TIMEOUT = 3.0  # must be shorter than the monitor's wait for our AUTH answer (5 s)
# the system's trusted authorities (Railway's real HTTPS certificate) + our own cert.pem
CONTEXT = tls_context(os.environ.get("WM_TLS_CA"))


# Odmowa uwierzytelnienia; tekst (np. "token expired") Central odsyła monitorowi w KO.
class AuthDenied(Exception):
    pass


# Ten sam skrót co w Registry: porównujemy skróty, tokenu nie zapisujemy nigdzie.
def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


# POST /auth do Registry. Zwraca odpowiedź JSON (200) albo rzuca AuthDenied z powodem
# od Registry (401/404). Brak odpowiedzi -> OSError/URLError leci dalej do verify().
def ask_registry(ws_id: str, token: str) -> dict:
    body = json.dumps({"ws_id": ws_id, "token": token}).encode()
    req = urllib.request.Request(f"{REGISTRY_URL}/auth", data=body, method="POST",
                                 headers={"X-Registry-Key": REGISTRY_KEY,
                                          "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=REGISTRY_TIMEOUT, context=CONTEXT) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        if e.code not in (401, 404):
            raise  # e.g. 5xx: Registry is there but not usable -> same as "not responding"
        # Registry's clear "no": not registered / invalid token / token expired
        reason = f"rejected by WM_Registry (HTTP {e.code})"
        try:
            reason = json.loads(e.read())["error"]
        except (ValueError, KeyError):
            pass  # keep the generic reason
        raise AuthDenied(reason) from e


# Główna funkcja: (lokalizacja, region, skąd_wiemy) dla poprawnego tokenu, inaczej
# AuthDenied. 1) pytamy Registry -> zapis w cache; 2) Registry milczy -> cache.
def verify(ws_id: str, token: str) -> tuple[str, str, str]:
    """Check AUTH's token. Returns (location, region, source) or raises AuthDenied."""
    conn = db.connect()  # own connection: called from a monitor's thread
    try:
        try:
            answer = ask_registry(ws_id, token)
        except AuthDenied:
            db.delete_credentials(conn, ws_id)  # Registry says no: the cache must not say yes
            raise
        except (OSError, ValueError) as e:  # URLError is an OSError; ValueError = bad JSON
            print(f"[WM_Central] WM_Registry not responding ({e}), using cached credentials")
            return from_cache(conn, ws_id, token)
        db.save_credentials(conn, ws_id, answer["location"], answer["region"],
                            hash_token(token), answer["expires_at"])
        return answer["location"], answer["region"], "WM_Registry"
    finally:
        conn.close()


# Weryfikacja bez Registry: token musi pasować do zapisanego skrótu i nie może być
# przeterminowany. Inaczej odmowa – nie wpuszczamy nikogo "na słowo".
def from_cache(conn, ws_id: str, token: str) -> tuple[str, str, str]:
    row = db.get_credentials(conn, ws_id)
    if row is None or not hmac.compare_digest(row["token_hash"], hash_token(token)):
        raise AuthDenied("WM_Registry not responding and station not verified before")
    if row["expires"] <= time.time():
        raise AuthDenied("token expired")
    return row["location"], row["region"], "cache (WM_Registry not responding)"
