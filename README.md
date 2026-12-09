# WaterManagement (SD 26/27, Universidad de Alicante)

A distributed simulation of a city irrigation network. Watering stations (WS) are
monitored and controlled by a central system; field operators (FO) request irrigation.
Release 2 adds a station registry, a weather office, a REST API with a public web page,
and security: tokens, TLS, a symmetric key per station, key revocation and an audit log.

Author: Dawid Kałucki

## Components

| Module | Package | Role | Talks to |
|---|---|---|---|
| **WM_Central** | `WM_Central/` | SQLite DB, authenticates stations, authorizes irrigation, issues and revokes station keys, audit log, admin console + admin web page | WS_M via **TLS sockets**; WS_E, FO, API_Central via **Kafka**; Registry via **HTTPS** |
| **API_Central** | `WM_Central/` (`wm_central.api`) | REST API: the system's state for the Front, weather alerts from WM_W | Central (Kafka only) |
| **WM_Registry** | `WM_Registry/` | REST API over HTTPS: registers stations and gives them tokens | Monitors, Central, curl/Postman |
| **WM_W** | `WM_W/` | Weather office: every 4 s asks OpenWeather about each station's city, reports alerts | OpenWeather, API_Central (REST) |
| **WM_Front** | `WM_Front/` | Public read-only web page (Node.js, no npm packages) | API_Central (REST, proxied) |
| **WM_WS_M** (Monitor) | `WM_WS/WM_WS_M/` | Registers the station, authenticates with Central, health-checks its Engine, reports leaks | Registry (HTTPS), Central (TLS socket), Engine (socket) |
| **WM_WS_E** (Engine) | `WM_WS/WM_WS_E/` | Simulates the valve and flow meter, telemetry every second while watering | Monitor (socket), Central (encrypted Kafka) |
| **WM_FO** (Operator) | `WM_FO/` | Requests irrigation by hand or from a file, shows progress and the summary | Central (Kafka) |
| **WM_COMMON** | `WM_COMMON/` | Shared code: socket framing, messages, Kafka helpers, encryption, dual-stack servers | imported by all Python modules |

Station states: `AVAILABLE`, `WATERING`, `LEAK`, `OUT_OF_SERVICE`, `DISCONNECTED`.
A healthy station is `OUT_OF_SERVICE` while it is blocked by the admin, its keys are
revoked, or WM_W reports bad weather for it (a running irrigation ends normally first).

Regions: `NORTE`, `CENTRO`, `SUR`. Every station and operator belongs to one; an operator
may only water stations in their own region. Sample operators: OP1 NORTE, OP2 CENTRO, OP3 SUR.
Stations are not seeded any more: a station exists once it registers in WM_Registry and
authenticates with Central.

## Security (Release 2)

| What | How |
|---|---|
| Station registration | Monitor menu `r` → `PUT /stations/<id>` on WM_Registry (HTTPS) → a token valid `WM_TOKEN_TTL` s; the Registry stores only its SHA-256 |
| Station authentication | `AUTH#<ws_id>#<token>#<ip>` to Central; Central checks it with Registry `POST /auth` and caches the result (Registry down → cached credentials still work) |
| Secure channels | TLS (self-signed certificate, `certs/make_certs.sh`) on Registry and on Central's socket; Railway domains are HTTPS |
| Symmetric key per station | Central generates a Fernet key per station (`ws_keys` table), sends it in `OK#…#<key>` inside TLS; the monitor hands it to its engine |
| Encrypted traffic | Socket messages after AUTH and every message on `wm.ws.*` are Fernet-encrypted with the station's key; a wrong key → "Unintelligible messages" on both sides, cleared automatically when messages are readable again |
| Key revocation | Admin `revoke <ws>` → engine gets `REVOKED`, key deleted, station `OUT_OF_SERVICE`, monitor disconnected; monitor menu `a` authenticates again and gets a new key |
| Client authentication | Registry: header `X-Registry-Key`; API_Central writes: header `X-API-Key`; admin page: HTTP Basic (`admin` / `WM_ADMIN_PASSWORD`) |
| Audit log | Central: table `audit` + `audit.log` (JSON lines): time, who, IP, action, details |
| Secrets | Never in code or images: `.env` (git-ignored) locally, service variables on Railway |

## Protocols

**Sockets** (`wm_common/protocol.py`, `wm_common/messages.py`): every message is framed as
`<STX>data<ETX><LRC>` (LRC = XOR of the data bytes) and answered with `ACK`/`NACK`
(resent up to 3 times). The data is `OPCODE#field#field`:

| Opcode | Direction | Meaning |
|---|---|---|
| `AUTH#<ws_id>#<token>#<ip>` | Monitor → Central | log in; answer `OK#<location>#<region>#<key>` or `KO#<reason>` |
| `PING#<ws_id>`, `LEAK#<ws_id>`, `RECOVERED#<ws_id>` | Monitor → Central | heartbeat, fault, fault fixed (encrypted) |
| `IDENTIFY#<ws_id>#<location>#<region>#<key>` | Monitor → Engine | who the engine is and its key |
| `HEALTH#<UP\|DOWN>` | Monitor → Engine | health check every second (+ is Central reachable) |
| `OK[#info]`, `KO[#reason]` | replies | |

**Kafka** (`wm_common/kafka_msgs.py`): JSON messages; every topic has one partition per region
(0 = NORTE, 1 = CENTRO, 2 = SUR). FO and WS_E read only their region's partition.

| Topic | Key | Written by | Read by | Messages |
|---|---|---|---|---|
| `wm.fo.requests` | operator_id | FO, Central admin | Central | `IRRIGATION_REQUEST` |
| `wm.fo.notifications` | operator_id | Central | FO | `REQUEST_STATUS`, `STATIONS`, `INTERRUPTED`, relayed `TELEMETRY`/`FINISHED`/`RESUMED` |
| `wm.ws.commands` 🔒 | ws_id | Central | WS_E | `START`, `STOP`, `BLOCK`, `ACTIVATE`, `REQUEST_STATUS`, `REVOKED`, `WEATHER_ALERT`, `WEATHER_OK` |
| `wm.ws.events` 🔒 | ws_id | WS_E | Central | `TELEMETRY`, `FINISHED`, `RESUMED`, `IRRIGATION_REQUEST`, `KEY_CHECK` |
| `wm.central.state` | central | Central | API_Central | `STATE` (full snapshot every 1 s, kept 10 min) |
| `wm.central.weather` | ws_id | API_Central | Central | `WEATHER` (alert / weather / WM_W error) |

🔒 = the value is encrypted with the station's key; the Kafka key (ws_id) stays readable so
the receiver knows which key to use. `wm.central.*` always uses partition 0.

## REST APIs

**WM_Registry** (HTTPS, header `X-Registry-Key` required):

| Method | Path | Result |
|---|---|---|
| `PUT` | `/stations/<id>` `{"location", "region"}` | registers / re-registers → `{"token", "expires"}` |
| `GET` | `/stations`, `/stations/<id>` | registered stations (never tokens) |
| `DELETE` | `/stations/<id>` | unregisters |
| `POST` | `/auth` `{"ws_id", "token"}` | for Central: 200 `{location, region}`, 401 invalid/expired token, 404 not registered |

**API_Central** (GET is public, writes need header `X-API-Key`):

| Method | Path | Result |
|---|---|---|
| `GET` | `/status` | is Central alive (snapshot not older than 5 s) |
| `GET` | `/stations`, `/stations/<id>`, `/irrigations`, `/operators`, `/requests`, `/events`, `/weather` | Central's latest state; every answer has `"central": "OK"` or `"WM_Central not responding"` |
| `PUT` | `/weather/<ws_id>` | WM_W reports weather / an alert / an error |
| `DELETE` | `/weather/<ws_id>` | the alert is over |

```bash
curl --cacert certs/cert.pem -H "X-Registry-Key: $WM_REGISTRY_KEY" https://localhost:8443/stations
curl http://localhost:8000/stations
```

## Running

Requirements: Docker. For running without containers also [uv](https://docs.astral.sh/uv/)
(Python 3.12) and Node.js ≥ 18 for the Front.

Once: `./certs/make_certs.sh` (TLS certificate) and `cp .env.example .env` (fill in the secrets).

### Everything in Docker (one machine)

```bash
docker compose up -d --build                 # Kafka, Registry, Central, API_Central, WM_W, Front, WS2, WS3
docker compose attach monitor-ws2            # "r" = register, then the station connects (leave: Ctrl+P Ctrl+Q)
docker compose run --rm --build fo           # an operator (OP1, NORTE), interactive
docker compose attach engine-ws2             # engine menu: w / s / f / k
docker compose down                          # stop (volumes are kept; down -v deletes them)
```

Pages: Front <http://localhost:3000>, Central admin <http://localhost:8080>,
API_Central <http://localhost:8000/status>, Registry <https://localhost:8443>.

### Cloud + lab (Release 2 deployment)

| Where | What | File |
|---|---|---|
| Railway | Kafka, WM_Registry, WM_Central, API_Central | Dockerfiles per service (`RAILWAY_DOCKERFILE_PATH`) |
| Laptop | WM_Front (against API_Central in the cloud) | `docker-compose.front.yml` |
| Lab machine 1 | WM_FO, WM_W | `docker-compose.lab1.yml` |
| Lab machine 2 | stations (monitor + engine), one compose project each | `docker-compose.lab2.yml` |

The usage (commands, what goes into `.env`) is in each compose file's header.
On Railway every service built from this repo sets `RAILWAY_DOCKERFILE_PATH`
(`WM_Registry/Dockerfile`, `WM_Central/Dockerfile`, `WM_Central/Dockerfile.api`); Kafka is
the `apache/kafka` image with an internal listener (private network) and an external one
(TCP Proxy, for the lab machines).

### Without containers (uv)

```bash
docker compose up -d kafka                   # only the broker
uv sync
uv run python -m wm_central.seed             # create wm_central.db with the operators
export WM_REGISTRY_KEY=... WM_API_KEY=... WM_TLS_CERT=certs/cert.pem WM_TLS_KEY=certs/key.pem WM_TLS_CA=certs/cert.pem
uv run WM_Registry                           # each in its own terminal
uv run WM_Central 5500 localhost:9092
uv run API_Central 8000 localhost:9092
uv run WM_W http://localhost:8000            # needs WM_OPENWEATHER_KEY
uv run WM_WS_M 6001 localhost:5500 WS2 --location Alicante --region NORTE
uv run WM_WS_E localhost:9092 localhost:6001
uv run WM_FO   localhost:9092 OP1 NORTE [requests_file]
API_CENTRAL_URL=http://localhost:8000 node WM_Front/server.js
```

### Command-line arguments

| Module | Arguments |
|---|---|
| WM_Central | `[socket_port] [kafka_host:port] [--http-port N]` (defaults: `$WM_SOCKET_PORT`/5500, `$WM_KAFKA`, `$PORT`/8080) |
| API_Central | `[port] [kafka_host:port]` (defaults: `$PORT`/8000, `$WM_KAFKA`) |
| WM_Registry | `[port]` (default `$PORT`/8443) |
| WM_W | `[api_central_url] [--cities FILE]` (defaults: `$WM_API_CENTRAL`, `cities.json`) |
| WM_WS_M | `<engine_port> <central_host:port> <ws_id> [--registry URL] [--registry-key K] [--ca FILE] [--location L] [--region R]` |
| WM_WS_E | `<kafka_host:port> <monitor_host:port>` |
| WM_FO | `<kafka_host:port> <operator_id> <region> [requests_file]` |

### Environment variables

| Variable | Used by | Meaning |
|---|---|---|
| `WM_REGISTRY_KEY` | Registry, Central, monitors | shared secret for `X-Registry-Key` |
| `WM_API_KEY` | API_Central, WM_W | shared secret for `X-API-Key` (weather writes) |
| `WM_OPENWEATHER_KEY` | WM_W | OpenWeather API key |
| `WM_TOKEN_TTL` | Registry | token lifetime in seconds (default 3600) |
| `WM_TLS_CERT`, `WM_TLS_KEY` | Registry, Central | certificate and private key (files); Central also accepts the content in `*_PEM` |
| `WM_TLS_CA` | Central, monitors | extra certificate to trust (our self-signed one) |
| `WM_REGISTRY_URL` | Central, monitors | where WM_Registry is |
| `WM_ADMIN_PASSWORD` | Central | password of the admin page (user `admin`) |
| `WM_KAFKA`, `WM_CENTRAL`, `WM_API_CENTRAL` | lab machines | cloud addresses |
| `WM_PUBLIC_IP` | FO, monitors | this machine's IP for the audit log |
| `API_CENTRAL_URL` | Front | where API_Central is |
| `PORT` | Central, API_Central, Registry, Front | web port (Railway sets it) |

### Menus and commands

| Program | Commands |
|---|---|
| Central console / admin page | `start <ws\|all> <secs>`, `block <ws\|all>`, `activate <ws\|all>`, `revoke <ws>`, `help` |
| WM_WS_M | `r` register, `d` unregister, `s` status, `a` authenticate again (after a revoke) |
| WM_WS_E | `w <op> <secs>` ask for irrigation, `s` stop, `f` fault on/off, `k` wrong key on/off |
| WM_W | `l` list stations and weather, `c <ws> [city]` change a station's city (no city = from its registration), `q` quit |
| WM_FO | `list`, `<ws> <secs>`, empty line = quit |

Requests file: one `<ws_id> <seconds>` per line; blank lines and `#` comments are skipped.

## AI usage

The prompts used with AI assistants are in [`Prompts.md`](Prompts.md).
