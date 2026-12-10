# WM_W – Weather Control Office (Release 2). Co 4 s, dla każdej stacji:
#   1) bierze listę stacji z API_Central (GET /stations) – stąd ID i lokalizacja,
#   2) miasto = to z pliku cities.json (zmienione menu "c" albo ręcznie w pliku),
#      a jeśli go tam nie ma – lokalizacja podana przy rejestracji stacji,
#   3) pyta OpenWeather o aktualną pogodę w tym mieście,
#   4) alert = mróz (temp < 0 °C) albo opady (deszcz, mżawka, burza, śnieg),
#   5) wysyła wynik do API_Central: PUT /weather/<ws_id> {"alert", "city", "temp",
#      "description"} – co cykl, także bez alertu (alert=false = "pogoda jest dobra"),
#      więc po restarcie Central / API_Central stan sam się wyrównuje w <= 4 s.
#      Central reaguje tylko na ZMIANĘ alertu.
# Błędy: brak połączenia z OpenWeather -> "Unable to access the weather. Connection to
# OpenWeather not available." (wypisany i wysłany do API_Central w polu "error", z
# OSTATNIM znanym alertem – awaria OpenWeather nie odwołuje mrozu); brak API_Central ->
# "API_Central not responding". Program nie kończy się przy żadnym z nich – ponawia co 4 s.
# Klucze nie są w kodzie: WM_OPENWEATHER_KEY i WM_API_KEY ze zmiennych środowiskowych
# albo z pliku .env (KLUCZ=wartość w każdej linii; .env jest w .gitignore).
"""WM_W: checks the weather of every station on OpenWeather and reports alerts."""
import argparse
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

INTERVAL = 4.0  # seconds between weather checks (PDF)
TIMEOUT = 3.0  # seconds to wait for OpenWeather / API_Central
OPENWEATHER_URL = os.environ.get("WM_OPENWEATHER_URL",
                                 "https://api.openweathermap.org/data/2.5/weather")
BAD_WEATHER = {"Rain", "Drizzle", "Thunderstorm", "Snow"}  # weather[0].main from OpenWeather
NO_WEATHER = "Unable to access the weather. Connection to OpenWeather not available."
NO_API = "API_Central not responding"
MENU = ("[WM_W] menu: c <ws_id> <city> = change a station's city, "
        "c <ws_id> = back to its registered location, l = list, q = quit")


# Czyta plik .env (jeśli jest) do zmiennych środowiskowych. Zmienna już ustawiona
# w systemie wygrywa (setdefault) – tak samo działa docker compose.
def load_env(path: str = ".env") -> None:
    if not os.path.exists(path):
        return
    for line in Path(path).read_text().splitlines():
        name, sep, value = line.partition("=")
        if sep and not line.lstrip().startswith("#"):
            os.environ.setdefault(name.strip(), value.strip().strip('"'))


# Miasta zmienione ręcznie: {ws_id: miasto}, plik JSON czytany od nowa w KAŻDYM cyklu,
# więc zmiana w pliku (albo menu "c") działa bez restartu. Zły / brak pliku -> {}.
class Cities:
    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = threading.Lock()  # the menu writes, the weather loop reads

    def read(self) -> dict[str, str]:
        with self._lock:
            try:
                data = json.loads(Path(self.path).read_text())
                return {str(k): str(v) for k, v in data.items()}
            except (OSError, ValueError, AttributeError):
                return {}

    # city=None: usuwa wpis (stacja wraca do lokalizacji z rejestracji).
    def set(self, ws_id: str, city: str | None) -> None:
        cities = self.read()
        if city is None:
            cities.pop(ws_id, None)
        else:
            cities[ws_id] = city
        with self._lock:
            Path(self.path).write_text(json.dumps(cities, indent=2) + "\n")


# Zapytanie HTTP z JSON-em w obie strony (urllib, jak monitor przy Registry).
# Błąd sieci / HTTP -> wyjątek z urllib (łapie go wywołujący).
def http_json(url: str, method: str = "GET", body: dict | None = None,
              headers: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method,
                                     headers={"Content-Type": "application/json",
                                              **(headers or {})})
    with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
        return json.loads(response.read())


# Pogoda w mieście z OpenWeather: (alert, temperatura, opis) albo wyjątek WeatherError
# z czytelnym powodem. units=metric -> stopnie Celsjusza.
class WeatherError(Exception):
    pass


def check_weather(city: str, api_key: str) -> tuple[bool, float, str]:
    query = urllib.parse.urlencode({"q": city, "units": "metric", "appid": api_key})
    try:
        data = http_json(f"{OPENWEATHER_URL}?{query}")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            raise WeatherError(f"city {city!r} not found on OpenWeather") from e
        if e.code == 401:
            raise WeatherError("OpenWeather rejected WM_OPENWEATHER_KEY") from e
        raise WeatherError(NO_WEATHER) from e
    except (OSError, ValueError) as e:  # no network, timeout, not JSON
        raise WeatherError(NO_WEATHER) from e
    try:
        temp = float(data["main"]["temp"])
        main, description = data["weather"][0]["main"], data["weather"][0]["description"]
    except (KeyError, IndexError, TypeError, ValueError) as e:
        raise WeatherError(f"unexpected answer from OpenWeather ({e!r})") from e
    return temp < 0 or main in BAD_WEATHER, temp, description


# Wspólny stan pętli i menu: ostatni raport każdej stacji (do "l" i do wypisywania tylko
# zmian) oraz to, czy API_Central odpowiada (komunikat tylko przy zmianie).
class Office:
    def __init__(self, api_url: str, api_key: str, weather_key: str, cities: Cities) -> None:
        self.api_url, self.api_key, self.weather_key = api_url.rstrip("/"), api_key, weather_key
        self.cities = cities
        self.reports: dict[str, dict] = {}  # ws_id -> latest report sent
        self.api_up: bool | None = None

    def set_api_up(self, up: bool) -> None:
        if up != self.api_up:
            print(f"[WM_W] {'API_Central is up' if up else NO_API}")
        self.api_up = up

    # Jeden cykl: stacje z API_Central, pogoda każdej, PUT z wynikiem.
    def cycle(self) -> None:
        try:
            stations = http_json(f"{self.api_url}/stations")["data"] or []
        except (OSError, ValueError, KeyError, TypeError):
            self.set_api_up(False)
            return
        self.set_api_up(True)
        cities = self.cities.read()
        for station in stations:
            ws_id = station["id"]
            city = cities.get(ws_id, station["location"])
            last = self.reports.get(ws_id, {})
            try:
                alert, temp, description = check_weather(city, self.weather_key)
                report = {"alert": alert, "city": city, "temp": temp,
                          "description": description, "error": None}
            except WeatherError as e:
                # keep the last known alert: OpenWeather being down doesn't end a frost
                report = {"alert": last.get("alert", False), "city": city,
                          "temp": None, "description": None, "error": str(e)}
            self.send(ws_id, report, last)

    # PUT do API_Central i wypisanie, gdy coś się zmieniło (alert, miasto, błąd).
    def send(self, ws_id: str, report: dict, last: dict) -> None:
        try:
            http_json(f"{self.api_url}/weather/{urllib.parse.quote(ws_id)}", "PUT", report,
                      {"X-API-Key": self.api_key})
        except urllib.error.HTTPError as e:
            print(f"[WM_W] API_Central refused the weather of {ws_id}: HTTP {e.code}")
            return
        except OSError:
            self.set_api_up(False)
            return
        self.reports[ws_id] = report
        if any(report[k] != last.get(k) for k in ("alert", "city", "error")):
            print(f"[WM_W] {describe(ws_id, report)}")


# Jedna linia o stacji: "WS2 Oslo: -3.5 °C, light snow -> ALERT".
def describe(ws_id: str, report: dict) -> str:
    if report["error"]:
        return f"{ws_id} {report['city']}: {report['error']}"
    verdict = "ALERT (no irrigation)" if report["alert"] else "ok"
    return f"{ws_id} {report['city']}: {report['temp']} °C, {report['description']} -> {verdict}"


# Wątek pogody: cykl co 4 s w nieskończoność.
def weather_loop(office: Office) -> None:
    while True:
        office.cycle()
        time.sleep(INTERVAL)


# Menu w wątku głównym: zmiana miasta bez restartu (zapis do cities.json, działa
# w następnym cyklu) i lista ostatnich raportów.
def menu(office: Office) -> None:
    while True:
        print(MENU)  # before every command: the options are always in sight
        try:
            parts = input("[WM_W] > ").split(maxsplit=2)
        except EOFError:  # no keyboard (e.g. in Docker without -it): just keep working
            threading.Event().wait()
            return
        if not parts:
            continue
        if parts[0] == "q":
            return
        if parts[0] == "l":
            if not office.reports:
                print("[WM_W] no stations yet")
            for ws_id, report in sorted(office.reports.items()):
                print(f"[WM_W]   {describe(ws_id, report)}")
        elif parts[0] == "c" and len(parts) >= 2:
            city = parts[2] if len(parts) == 3 else None
            office.cities.set(parts[1], city)
            print(f"[WM_W] {parts[1]}: city {city or 'from its registration'} "
                  f"(from the next check)")
        else:
            print(f"[WM_W] unknown command: {' '.join(parts)}")


# Start: adres API_Central (argument albo $WM_API_CENTRAL), klucze z env / .env.
def run() -> None:
    load_env()
    parser = argparse.ArgumentParser(prog="WM_W")
    parser.add_argument("api_central", nargs="?", default=os.environ.get("WM_API_CENTRAL"),
                        help="API_Central URL, e.g. http://localhost:8000 "
                             "(default: $WM_API_CENTRAL)")
    parser.add_argument("--cities", default=os.environ.get("WM_CITIES", "cities.json"),
                        help="JSON file {ws_id: city} (default: $WM_CITIES or cities.json)")
    args = parser.parse_args()
    if not args.api_central:
        parser.error("no API_Central: pass its URL or set WM_API_CENTRAL")
    weather_key, api_key = os.environ.get("WM_OPENWEATHER_KEY"), os.environ.get("WM_API_KEY")
    if not weather_key or not api_key:
        parser.error("set WM_OPENWEATHER_KEY and WM_API_KEY (environment or .env file)")

    office = Office(args.api_central, api_key, weather_key, Cities(args.cities))
    print(f"[WM_W] checking the weather every {INTERVAL:.0f} s, API_Central at "
          f"{args.api_central}, cities in {args.cities}")
    threading.Thread(target=weather_loop, args=(office,), daemon=True).start()
    menu(office)


# Funkcja uruchamiana komendą WM_W; Ctrl+C kończy bez śladu stosu.
def main() -> None:
    try:
        run()
    except KeyboardInterrupt:
        print("[WM_W] stopped (Ctrl+C)")
