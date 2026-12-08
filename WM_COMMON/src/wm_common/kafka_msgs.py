# Strona KAFKI w protokole – wspólna dla wszystkich aplikacji: nazwy tematów, typy
# wiadomości, kodowanie JSON, tworzenie producentów i konsumentów. Kafka działa jak
# "skrzynka pocztowa" pośrodku: nadawca publikuje wiadomość w temacie, a każdy, kto
# subskrybuje ten temat, ją czyta – nadawca i odbiorca nie muszą się znać ani działać
# w tym samym momencie. Tabelka w docstringu niżej mówi, kto pisze i kto czyta każdy temat.
# Każdy temat ma tyle partycji, ile regionów: partycja nr i = region REGIONS[i].
"""Kafka side of the protocol: topics, message types, JSON encoding, client setup.

Topic                Key          Producer           Consumer    Message types
-------------------  -----------  -----------------  ----------  --------------------------------
wm.fo.requests       operator_id  WM_FO, Central(*)  WM_Central  IRRIGATION_REQUEST
wm.fo.notifications  operator_id  WM_Central         WM_FO       REQUEST_STATUS, STATIONS,
                                                                 INTERRUPTED, TELEMETRY,
                                                                 FINISHED, RESUMED (relayed)
wm.ws.commands       ws_id        WM_Central         WM_WS_E     START, STOP, BLOCK, ACTIVATE,
                                                                 REQUEST_STATUS, REVOKED,
                                                                 WEATHER_ALERT, WEATHER_OK
wm.ws.events         ws_id        WM_WS_E            WM_Central  TELEMETRY, FINISHED, RESUMED,
                                                                 IRRIGATION_REQUEST (menu "w"),
                                                                 KEY_CHECK (menu "k")
wm.central.state     "central"    WM_Central         API_Central STATE (every 1 s)
wm.central.weather   ws_id        API_Central        WM_Central  WEATHER
(*) the admin's "start" command

Every topic has one partition per region (partition i = REGIONS[i]); a message goes to
the partition of the region it concerns. The FO and the engine read only their region's
partition (assign); Central reads them all (subscribe). The FO never reads wm.ws.*:
Central relays what an operator needs. wm.central.* (Release 2) is not about one region:
it always uses partition 0 (CENTRAL_REGION), and Kafka keeps the state only for minutes.

Release 2: wm.ws.* is encrypted. The value of every message there is the whole JSON
encrypted with the station's own key (Fernet, wm_common.crypto); the Kafka key (ws_id)
stays readable, so the receiver knows which station's key opens it. wm.fo.* stays JSON
(the FO has no keys).

Every message value is a JSON object with a "type" field, e.g.
    {"type": "IRRIGATION_REQUEST", "request_id": "a1b2", "operator_id": "OP1",
     "ws_id": "WS2", "duration": 30, "region": "NORTE", "ip": "192.168.1.20"}
("ip" = the sender's address, Release 2: only for Central's audit log.)
"""

import json
import time
import uuid
from enum import StrEnum
from typing import NamedTuple

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewPartitions, NewTopic

from wm_common import crypto
from wm_common.regions import REGIONS

# Nazwy tematów: wm.fo.* to rozmowa z operatorami, wm.ws.* to rozmowa ze stacjami,
# wm.central.* (Release 2) to rozmowa Central <-> API_Central.
FO_REQUESTS = "wm.fo.requests"
FO_NOTIFICATIONS = "wm.fo.notifications"
WS_COMMANDS = "wm.ws.commands"
WS_EVENTS = "wm.ws.events"
# Central nie zależy od API_Central: tylko publikuje swój stan (STATE), a API_Central
# odkłada alerty pogodowe (WEATHER) w temacie, który Central czyta.
CENTRAL_STATE = "wm.central.state"
CENTRAL_WEATHER = "wm.central.weather"
TOPICS = (FO_REQUESTS, FO_NOTIFICATIONS, WS_COMMANDS, WS_EVENTS, CENTRAL_STATE,
          CENTRAL_WEATHER)
# wm.central.* dotyczy całego systemu, nie regionu: zawsze partycja 0 (pierwszy region).
CENTRAL_REGION = REGIONS[0]
# Snapshot co 1 s = ~86 tys. wiadomości na dobę, a liczy się tylko najnowszy, więc Kafka
# trzyma ten temat 10 minut (domyślnie 7 dni). Kafka kasuje całe segmenty pliku, dlatego
# segment też jest krótki (1 min) – inaczej nic nie zostałoby usunięte przez tydzień.
TOPIC_CONFIG = {CENTRAL_STATE: {"retention.ms": "600000", "segment.ms": "60000"}}
# Release 2: tematy stacji są szyfrowane kluczem stacji (klucz Kafki = ws_id)
SECURE_TOPICS = (WS_COMMANDS, WS_EVENTS)


# Zaszyfrowanej wiadomości nie da się odczytać kluczem, który mamy dla stacji `key`
# (inny klucz po drugiej stronie albo zmienione bajty). Rzuca ją poll_with_topic(),
# żeby odbiorca mógł zgłosić "Unintelligible messages" – Central wie z `key`, która stacja.
class UnintelligibleMessage(crypto.Unintelligible):
    def __init__(self, topic: str, key: str) -> None:
        super().__init__(f"{topic}: message about {key} can't be decrypted")
        self.topic, self.key = topic, key


# Pole "type" w każdym JSON-ie – po nim odbiorca wybiera, co zrobić
# (np. kafka_handler.consume w Central, handle_command w silniku, pętle w FO).
class MsgType(StrEnum):
    # wm.fo.requests, wm.ws.events (menu "w" silnika)
    IRRIGATION_REQUEST = (
        "IRRIGATION_REQUEST"  # request_id, operator_id, ws_id, duration, region
    )
    # wm.ws.commands
    START = "START"  # ws_id, request_id, operator_id, duration
    STOP = "STOP"  # ws_id, reason
    BLOCK = "BLOCK"  # ws_id
    ACTIVATE = "ACTIVATE"  # ws_id
    # Release 2: the admin revoked the station's key; the last message with the old key
    REVOKED = "REVOKED"  # ws_id
    # Release 2: WM_W reported bad weather for the station / the alert is over. The engine
    # only prints it: Central won't authorize new irrigations, a running one ends normally
    WEATHER_ALERT = "WEATHER_ALERT"  # ws_id, weather
    WEATHER_OK = "WEATHER_OK"  # ws_id
    # wm.ws.events (Central relays them to wm.fo.notifications)
    TELEMETRY = "TELEMETRY"  # ws_id, request_id, operator_id, flow, volume, elapsed
    FINISHED = "FINISHED"  # ws_id, request_id, operator_id, volume, duration, reason
    # engine restarted and continues an irrigation it had saved before it went down
    RESUMED = "RESUMED"  # ws_id, request_id, operator_id, duration, elapsed, volume
    # the engine's key changed (menu "k"): "can you still read me?" - nothing else to do
    KEY_CHECK = "KEY_CHECK"  # ws_id
    # wm.fo.notifications: the station failed while watering; it may still be RESUMED
    INTERRUPTED = "INTERRUPTED"  # ws_id, request_id, operator_id
    # wm.fo.notifications, wm.ws.commands (answer to the menu "w")
    REQUEST_STATUS = (
        "REQUEST_STATUS"  # request_id, operator_id, ws_id, region, status, reason
    )
    STATIONS = "STATIONS"  # stations: [{id, location, region, state}, ...]
    # wm.central.state: everything API_Central serves (Central's view of the whole system)
    STATE = "STATE"  # time, stations, irrigations, operators, requests, events
    # wm.central.weather: weather of a station from WM_W, through API_Central
    WEATHER = "WEATHER"  # ws_id, alert, city, temp, description, error, time, ip


# Etapy odpowiedzi Central na prośbę: RECEIVED -> AUTHORIZED albo DENIED.
# Wysyła kafka_handler.notify(); czyta FO (wait_for_verdict) i silnik (handle_command).
class Status(StrEnum):
    """The "status" field of REQUEST_STATUS."""

    RECEIVED = "RECEIVED"  # Central got the request and is checking it
    AUTHORIZED = "AUTHORIZED"  # all checks passed
    DENIED = "DENIED"  # a check failed; "reason" says which


# Dlaczego podlewanie się skończyło – pole "reason" w FINISHED, ustawiane w water()
# w silniku. Central (handle_finished) przy LEAK zostawia stację w stanie LEAK.
class EndReason(StrEnum):
    """The "reason" field of FINISHED."""

    TIME_LIMIT = "TIME_LIMIT"  # the requested duration was reached
    STOPPED = "STOPPED"  # the station's menu "s", or a STOP command from Central
    LEAK = "LEAK"  # a fault was detected while watering
    BLOCKED = "BLOCKED"  # Central put the station out of service
    REVOKED = "REVOKED"  # the admin revoked the station's key (Central ends it itself)


# Numer partycji regionu = jego pozycja w REGIONS. Nieznany region -> ValueError.
def partition_of(region: str) -> int:
    """partition_of("CENTRO") -> 1"""
    return REGIONS.index(region)


# Słownik pól -> bajty JSON z dopisanym polem "type". Używana przez publish().
# To jedyne miejsce, gdzie wiadomość staje się bajtami. Z `secret` (klucz stacji) cały
# JSON jest szyfrowany (crypto.encrypt) – tak idą wiadomości w wm.ws.*.
def encode(msg_type: MsgType, /, secret: str | None = None, **fields) -> bytes:
    """encode(MsgType.STOP, ws_id="WS1") -> b'{"type": "STOP", "ws_id": "WS1"}'"""
    text = json.dumps({"type": msg_type, **fields})
    return (crypto.encrypt(secret, text) if secret else text).encode()


# Bajty JSON -> słownik; "type" zamieniany na MsgType (nieznany typ -> ValueError).
# Używana przez poll_with_topic().
def decode(raw: bytes) -> dict:
    """The reverse of encode(). Raises ValueError on bad JSON or an unknown type."""
    msg = json.loads(raw)
    msg["type"] = MsgType(msg["type"])
    return msg


# Wysyła jedną wiadomość do partycji regionu `region` i czeka (flush), aż Kafka ją
# zapisze. Klucz dalej opisuje, kogo wiadomość dotyczy (ws_id / operator_id); partycję
# wybieramy sami (partition=), więc nie zależy ona od skrótu (hash) klucza.
# "/" = parametry przed nim są TYLKO pozycyjne, więc pole wiadomości też może nazywać się
# region (region=... trafia do **fields, a nie do parametru, który wybiera partycję).
# `secret` = klucz stacji `key`; w tematach wm.ws.* jest obowiązkowy – bez niego
# ValueError, bo jawna wiadomość w zaszyfrowanym temacie byłaby dziurą.
def publish(
    producer: Producer,
    topic: str,
    region: str,
    key: str,
    msg_type: MsgType,
    /,
    secret: str | None = None,
    **fields,
) -> None:  # / = positional-only parameters (pyrefly)
    """Send one message to `region`'s partition and wait until Kafka has stored it.
    Messages in SECURE_TOPICS are encrypted with `secret`, the station's key."""
    if topic in SECURE_TOPICS and not secret:
        raise ValueError(f"{topic} is encrypted, but there is no key for {key}")
    producer.produce(
        topic, key=key, value=encode(msg_type, secret=secret, **fields),
        partition=partition_of(region),
    )
    producer.flush()


# Jedna odebrana wiadomość: temat, klucz Kafki (ws_id / operator_id), treść i wiek
# (ile sekund temu została wysłana).
class Received(NamedTuple):
    topic: str
    key: str
    msg: dict
    age: float  # seconds since the producer sent it (Kafka stores the send time)


# Czeka max `timeout` s na następną wiadomość; zwraca Received albo None.
# Temat jest potrzebny Central: prośba z wm.fo.requests (od FO) dostaje odpowiedź
# gdzie indziej niż prośba z wm.ws.events (z menu silnika). Wiek też: po restarcie
# Central czyta zaległości i stare prośby musi odrzucić. Błędy Kafki i "śmieci"
# są pomijane, więc pętle wywołujące nie muszą ich obsługiwać.
# Release 2: wiadomość z wm.ws.* najpierw odszyfrowujemy kluczem stacji, który podaje
# funkcja `secret_of(klucz Kafki)`. Zwraca ona None, gdy wiadomość nas nie dotyczy (silnik:
# inna stacja) albo nie znamy klucza – wtedy wiadomość pomijamy. Zły klucz albo zmienione
# bajty -> UnintelligibleMessage (to wywołujący decyduje, jak zgłosić błąd).
def poll_with_topic(consumer: Consumer, timeout: float = 1.0,
                    secret_of=None) -> Received | None:
    """Wait up to `timeout` s for the next message. Returns it with its topic and age,
    or None if nothing arrived (empty, Kafka errors and garbage messages are skipped too).
    Raises UnintelligibleMessage if an encrypted message can't be decrypted."""
    raw = consumer.poll(timeout)
    if raw is None or raw.error():
        return None
    value, topic = raw.value(), raw.topic()
    if value is None or topic is None:
        return None
    raw_key = raw.key()  # bytes (or None when the producer gave no key)
    key = raw_key.decode() if isinstance(raw_key, bytes) else (raw_key or "")
    if topic in SECURE_TOPICS:
        secret = secret_of(key) if secret_of else None
        if secret is None:
            return None  # not for us, or a station whose key we don't have
        try:
            value = crypto.decrypt(secret, value.decode()).encode()
        except (crypto.Unintelligible, UnicodeDecodeError) as e:
            raise UnintelligibleMessage(topic, key) from e
    try:
        msg = decode(value)
    except (ValueError, KeyError) as e:
        print(f"[kafka] ignoring bad message ({e!r})")
        return None
    # timestamp() = (type, milliseconds); the producer sets it when sending
    _, sent_ms = raw.timestamp()
    age = max(0.0, time.time() - sent_ms / 1000) if sent_ms > 0 else 0.0
    return Received(topic, key, msg, age)


# Sama treść – dla tych, którzy czytają jeden temat (FO, silnik).
def poll(consumer: Consumer, timeout: float = 1.0, secret_of=None) -> dict | None:
    received = poll_with_topic(consumer, timeout, secret_of)
    return received.msg if received else None


# Losowe 8-znakowe ID prośby. Każda odpowiedź (REQUEST_STATUS, START, TELEMETRY,
# FINISHED) niesie to ID, więc FO wie, które wiadomości dotyczą jego prośby.
# Tworzą je: FO (run_request), admin.start w Central i menu "w" silnika.
def new_request_id() -> str:
    """Short unique ID that links a request to all its replies."""
    return uuid.uuid4().hex[:8]


# Wspólne ustawienia klienta Kafki: adres brokera + wyciszenie logów biblioteki.
# Używana przez make_producer, ensure_topics i new_consumer.
def base_config(broker: tuple[str, int]) -> dict:
    """Settings every Kafka client of ours shares."""
    host, port = broker
    return {
        "bootstrap.servers": f"{host}:{port}",
        # only critical messages: while Kafka is down the library retries by itself
        # and logs every failed attempt as an error (level 3), ~20 lines a second.
        # Our own code reports what matters (timeouts, retries) through exceptions.
        "log_level": 2,
    }


# Tworzy producenta (nadawcę). Każda aplikacja tworzy jednego przy starcie
# (Central, silnik, FO) i przekazuje go wszędzie, gdzie trzeba coś opublikować.
def make_producer(broker: tuple[str, int]) -> Producer:
    return Producer(base_config(broker))


# Tworzy nasze tematy (po jednej partycji na region), jeśli jeszcze nie istnieją.
# Temat założony wcześniej z mniejszą liczbą partycji (np. stary, z 1 partycją) dostaje
# brakujące partycje. Liczbę partycji można tylko ZWIĘKSZYĆ, nigdy zmniejszyć.
# Wołają ją: Central na starcie (przed pierwszą publikacją) i new_consumer().
def ensure_topics(broker: tuple[str, int]) -> None:
    """Create our topics with one partition per region, or add the missing partitions.
    (A consumer can't subscribe to a topic that was never created, and a producer
    can't write to a partition that doesn't exist.)"""
    admin = AdminClient(base_config(broker))
    wanted = [
        NewTopic(t, num_partitions=len(REGIONS), replication_factor=1,
                 config=TOPIC_CONFIG.get(t, {}))
        for t in TOPICS
    ]
    # without a timeout this waits silently for as long as Kafka is down
    for future in admin.create_topics(wanted, request_timeout=10).values():
        try:
            future.result()  # wait for the broker's answer
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise

    existing = admin.list_topics(timeout=10).topics
    grow = [
        NewPartitions(t, len(REGIONS))
        for t in TOPICS
        if t in existing and len(existing[t].partitions) < len(REGIONS)
    ]
    if not grow:
        return
    for future in admin.create_partitions(grow, request_timeout=10).values():
        try:
            future.result()
        except KafkaException as e:  # another app has just grown it: fine
            if e.args[0].code() != KafkaError.INVALID_PARTITIONS:
                raise


# Tworzy konsumenta (odbiorcę), jeszcze bez tematów. Najpierw upewnia się, że tematy
# istnieją. durable=False (silnik): nowa grupa przy każdym starcie, czyta tylko
# wiadomości od teraz. durable=True (FO "fo-OP1", Central "central"): stała grupa, Kafka
# pamięta pozycję czytania, więc po restarcie dostaje to, co przegapił.
def new_consumer(broker: tuple[str, int], name: str, durable: bool = False) -> Consumer:
    """durable=False: a fresh group every run, it only sees messages produced from now on.
    durable=True: the group is always `name`, so Kafka remembers where we stopped
    reading and, after a restart, first delivers everything we missed."""
    ensure_topics(broker)
    config = {
        **base_config(broker),
        "auto.offset.reset": "latest",
    }  # first run: start at the end
    if durable:
        config |= {
            "group.id": name,
            # static membership: after a crash the restarted consumer takes its old place
            # at once, instead of waiting ~45 s for Kafka to declare the old one dead
            "group.instance.id": name,
            "enable.auto.commit": True,  # store our reading position...
            "auto.commit.interval.ms": 1000,  # ...every second
        }
    else:
        config |= {
            "group.id": f"{name}-{uuid.uuid4().hex[:8]}",  # new group every run
            "enable.auto.commit": False,  # throwaway group: nothing to remember
        }
    return Consumer(config)


# Central: konsument WSZYSTKICH partycji tematów (subscribe). Czeka, aż broker naprawdę
# przydzieli partycje (inaczej pierwsze wiadomości mogłyby przepaść); po `timeout` s
# rzuca ConnectionError (Central łapie go i ponawia w connect_consumer).
# Wiadomość odebrana w trakcie czekania nie ginie: cofamy się do niej (seek).
def make_consumer(
    broker: tuple[str, int],
    name: str,
    topics: list[str],
    timeout: float = 15.0,
    durable: bool = False,
) -> Consumer:
    """A consumer of every partition of `topics`. Returns once the broker has
    actually assigned the topics to it."""
    host, port = broker
    consumer = new_consumer(broker, name, durable)
    assigned = []
    consumer.subscribe(topics, on_assign=lambda c, partitions: assigned.append(True))
    deadline = time.monotonic() + timeout
    while not assigned:  # on_assign is called from inside poll()
        if time.monotonic() > deadline:
            consumer.close()  # the caller may retry: don't leak this one
            raise ConnectionError(f"Kafka at {host}:{port} did not assign {topics}")
        raw = consumer.poll(0.2)
        if raw is not None and not raw.error():
            # the same poll() that assigned the partitions may already return the first
            # message: rewind to it, so the caller's own poll() reads it instead of losing it
            topic, partition, offset = raw.topic(), raw.partition(), raw.offset()
            assert topic is not None and partition is not None and offset is not None
            consumer.seek(TopicPartition(topic, partition, offset))
    if durable:
        # A brand-new group has no stored position yet: if we crashed before the first
        # auto-commit, the restart would jump to "latest" and skip what we missed.
        # So store "the end of the topic" as our position straight away.
        saved = consumer.committed(consumer.assignment(), timeout=10)
        fresh = [
            TopicPartition(p.topic, p.partition, consumer.get_watermark_offsets(p)[1])
            for p in saved
            if p.offset < 0
        ]  # negative offset = nothing stored
        if fresh:
            consumer.commit(offsets=fresh, asynchronous=False)
    return consumer


# FO i silnik: czytają TYLKO partycję swojego regionu. assign() zamiast subscribe():
# sami wybieramy partycje, bez grupy, która by je dzieliła. Pozycja startowa: zapamiętana
# przez trwałą grupę (durable, FO po restarcie) albo koniec partycji (high watermark).
# Koniec podajemy jako konkretny numer, więc wszystko, co ktoś wyśle po tym wywołaniu,
# na pewno przeczytamy. Błąd Kafki -> KafkaException (wywołujący może ponowić).
def assign_region(
    consumer: Consumer, topics: list[str], region: str, durable: bool = False
) -> None:
    """Read only `region`'s partition of `topics`, starting where a durable group
    stopped last time, or else at the current end of the partition."""
    partition = partition_of(region)
    start = [TopicPartition(t, partition) for t in topics]
    if durable:
        start = consumer.committed(start, timeout=10)  # offset < 0: nothing stored yet
    for tp in start:
        if tp.offset < 0:
            tp.offset = consumer.get_watermark_offsets(tp, timeout=10)[1]
    consumer.assign(start)
    if durable:
        # store the start position at once, so a crash before the first auto-commit
        # doesn't make the next run skip what it missed
        consumer.commit(offsets=start, asynchronous=False)
