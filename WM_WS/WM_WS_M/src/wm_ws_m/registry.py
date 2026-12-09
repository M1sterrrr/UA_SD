# Klient WM_Registry po stronie monitora (Release 2). Monitor rejestruje w nim swoją
# stację (menu "r"), wyrejestrowuje ją ("d") i sprawdza status ("s"). Token z rejestracji
# zapisujemy w pliku wm_ws_m_<id>.json, bo Registry pokazuje go tylko RAZ, a monitor
# potrzebuje go po każdym restarcie (od M6 wysyła go Central w AUTH).
# Połączenie: HTTPS (urllib.request z biblioteki standardowej). Certyfikat Registry jest
# self-signed, więc podajemy plik cert.pem, któremu ufamy (--ca); na Railway domena ma
# prawdziwy certyfikat i --ca nie jest potrzebne.
"""The monitor's client of WM_Registry: register, unregister, status; keeps the token."""
import json
import os
import threading
import urllib.error
import urllib.request

from wm_common.crypto import tls_context

REGISTRY_TIMEOUT = 5.0  # seconds to wait for WM_Registry
STATE_DIR = os.environ.get("WM_STATE_DIR", ".")  # where the token file is kept


# Błąd rozmowy z Registry z czytelnym komunikatem dla operatora stacji.
class RegistryError(Exception):
    pass


class RegistryClient:
    """Talks to WM_Registry over HTTPS and keeps this station's token in a file."""

    # url = np. https://localhost:8443, api_key = wartość nagłówka X-Registry-Key,
    # ca = dodatkowy plik certyfikatu, któremu ufamy (oprócz zaufanych urzędów systemu).
    def __init__(self, url: str, api_key: str, ca: str | None, ws_id: str) -> None:
        self.url = url.rstrip("/")
        self.api_key = api_key
        self.ws_id = ws_id
        self.context = tls_context(ca)  # checks cert + host name
        self.path = os.path.join(STATE_DIR, f"wm_ws_m_{ws_id}.json")
        self.saved: dict | None = None        # contents of the token file
        self.registered = threading.Event()   # set while we have a token
        self.load()

    # Czyta plik z tokenem (jeśli jest) – po restarcie monitora nie trzeba się
    # rejestrować od nowa.
    def load(self) -> None:
        try:
            with open(self.path, encoding="utf-8") as f:
                self.saved = json.load(f)
            self.registered.set()
        except (OSError, ValueError):
            self.saved = None

    # Token do AUTH w Central (od M6) albo None, gdy stacja nie jest zarejestrowana.
    @property
    def token(self) -> str | None:
        return self.saved["token"] if self.saved else None

    # Jedno żądanie do Registry: metoda, ścieżka, opcjonalne ciało JSON -> odpowiedź JSON.
    # Błąd HTTP (4xx/5xx) -> RegistryError z polem "error" z odpowiedzi; brak połączenia
    # (wyłączony Registry, zły adres, zły certyfikat) -> "WM_Registry is not responding."
    def request(self, method: str, path: str, body: dict | None = None) -> dict:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.url + path, data=data, method=method,
                                     headers={"X-Registry-Key": self.api_key,
                                              "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=REGISTRY_TIMEOUT,
                                        context=self.context) as resp:
                return json.loads(resp.read())
        except urllib.error.HTTPError as e:  # Registry answered, but with an error code
            try:
                reason = json.loads(e.read())["error"]
            except (ValueError, KeyError):
                reason = e.reason
            raise RegistryError(f"WM_Registry refused: {reason} (HTTP {e.code})") from e
        except (urllib.error.URLError, OSError, ValueError) as e:  # no answer at all
            raise RegistryError(f"WM_Registry is not responding. ({e})") from e

    # Menu "r": PUT /stations/<id> -> nowy token, zapisany w pliku. Ponowna rejestracja
    # daje nowy token, a stary przestaje działać.
    def register(self, location: str, region: str) -> str:
        answer = self.request("PUT", f"/stations/{self.ws_id}",
                              {"location": location, "region": region})
        self.saved = {"ws_id": self.ws_id, "token": answer["token"],
                      "location": answer["location"], "region": answer["region"],
                      "expires": answer["expires"]}
        with open(self.path, "w", encoding="utf-8") as f:
            json.dump(self.saved, f)
        self.registered.set()
        return (f"registered {self.ws_id} ({answer['location']}, {answer['region']}), "
                f"token valid until {answer['expires']}")

    # Menu "d": DELETE /stations/<id> i usunięcie pliku z tokenem. Gdy Registry i tak
    # nie zna stacji (404), lokalny token też jest bezużyteczny – kasujemy go.
    def unregister(self) -> str:
        try:
            self.request("DELETE", f"/stations/{self.ws_id}")
            result = f"{self.ws_id} unregistered"
        except RegistryError as e:
            if "HTTP 404" not in str(e):
                raise  # Registry down: keep the token, nothing changed there
            result = f"{self.ws_id} was not registered in WM_Registry"
        self.forget()
        return result

    # Usuwa lokalny token (np. po wyrejestrowaniu albo gdy Central powie, że jest zły).
    def forget(self) -> None:
        self.saved = None
        self.registered.clear()
        try:
            os.remove(self.path)
        except FileNotFoundError:
            pass

    # Menu "s": co mówi Registry (GET /stations/<id>) i co mamy w pliku.
    def status(self) -> str:
        local = (f"local token valid until {self.saved['expires']}" if self.saved
                 else "no local token")
        try:
            row = self.request("GET", f"/stations/{self.ws_id}")
        except RegistryError as e:
            return f"registry: {e}; {local}"
        valid = "valid" if row["token_valid"] else "EXPIRED - register again (r)"
        return (f"registry: registered {row['registered']} ({row['location']}, "
                f"{row['region']}), token {valid}, until {row['expires']}; {local}")

