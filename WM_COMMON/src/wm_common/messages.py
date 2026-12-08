# Druga warstwa protokołu gniazd: CO jest w środku ramki. Dane to tekst OPCODE#pole#pole,
# np. "AUTH#WS2". Moduł zamienia taki tekst na obiekt Message i z powrotem, a funkcje
# send()/recv() łączą to z ramkami z protocol.py. Używają go: Central (server.py),
# WM_WS_M (rozmowa z Central i z silnikiem) oraz WM_WS_E (odpowiedzi dla monitora).
# Release 2: z kluczem stacji (`key`) tekst wiadomości jest szyfrowany (crypto.encrypt)
# przed włożeniem do ramki – tak monitor i Central rozmawiają po AUTH. Szyfrogram Fernet
# to base64, więc nie zawiera STX, ETX ani "#" i ramki działają bez zmian.
"""Structure of the DATA part of a socket frame: OPCODE#field1#field2..."""
import socket
from dataclasses import dataclass, field
from enum import StrEnum

from wm_common import crypto
from wm_common.protocol import recv_msg, send_msg

SEPARATOR = "#"

# Pole wiadomości HEALTH: monitor przy okazji co sekundę mówi silnikowi, czy ma
# połączenie z Central (silnik nie ma do Central własnego gniazda, więc sam tego nie wie).
CENTRAL_UP = "UP"
CENTRAL_DOWN = "DOWN"

# Powód w KO od Central, gdy administrator unieważnił klucz stacji (revoke, Release 2):
# monitor nie łączy się wtedy sam ponownie, czeka na menu "a".
KEYS_REVOKED = "keys revoked"


# Wszystkie operacje przesyłane gniazdami; komentarze obok mówią, kto do kogo wysyła.
# Każda wiadomość dostaje odpowiedź OK albo KO (wzorzec zapytanie–odpowiedź).
class OpCode(StrEnum):
    """Every operation that can travel over our sockets."""

    # WM_WS_M -> WM_Central
    AUTH = "AUTH"            # AUTH#<ws_id>#<token>#<ip>  "I am <ws_id>, WM_Registry gave me <token>"
    LEAK = "LEAK"            # LEAK#<ws_id>          "my station has a fault"
    RECOVERED = "RECOVERED"  # RECOVERED#<ws_id>     "the fault is fixed"
    PING = "PING"            # PING#<ws_id>          "still alive" (heartbeat every few s)
    # WM_WS_M -> WM_WS_E
    IDENTIFY = "IDENTIFY"    # IDENTIFY#<ws_id>#<location>#<region>#<key>  "this is who you are"
    HEALTH = "HEALTH"        # HEALTH#<UP|DOWN>      "are you OK? (and: is Central reachable)"
    # Replies (any direction)
    OK = "OK"                # OK[#<info>]  (answer to AUTH: OK#<location>#<region>#<key>)
    KO = "KO"                # KO[#<reason>]


# Jedna wiadomość: kod operacji + lista pól tekstowych. @dataclass sam generuje
# __init__, __repr__ i porównywanie (==).
@dataclass
class Message:
    op: OpCode
    fields: list[str] = field(default_factory=list)

    # Message -> tekst "OP#pole#pole". Pilnuje, żeby żadne pole nie zawierało "#"
    # (zepsułoby podział). Używana w send() i w logach Central (server.py).
    def to_text(self) -> str:
        """Message(AUTH, ["WS1"]) -> "AUTH#WS1"."""
        for f in self.fields:
            if SEPARATOR in f:
                raise ValueError(f"field {f!r} must not contain {SEPARATOR!r}")
        return SEPARATOR.join([self.op, *self.fields])

    # Tekst -> Message. Nieznany kod operacji rzuca ValueError (przez OpCode(op)) – łapią go
    # pętle w server.py, WM_WS_M i WM_WS_E. Wołana przez recv().
    @classmethod
    def from_text(cls, text: str) -> "Message":
        """"AUTH#WS1" -> Message(AUTH, ["WS1"]). Raises ValueError on unknown opcode."""
        op, *fields = text.split(SEPARATOR)
        return cls(OpCode(op), fields)


# Wysyła obiekt Message: to_text() (+ szyfrowanie kluczem `key`, jeśli podany)
# + send_msg() (ramka i czekanie na ACK). Główna funkcja wysyłania w Central, monitorze
# i silniku.
def send(sock: socket.socket, message: Message, key: str | None = None) -> None:
    """Send a Message as a framed, ACKed socket message (encrypted with `key` if given)."""
    text = message.to_text()
    send_msg(sock, crypto.encrypt(key, text) if key else text)


# Odbiera jedną wiadomość: recv_msg() (ramka + ACK) + odszyfrowanie kluczem `key` (jeśli
# podany) + from_text(). Blokuje, dopóki coś nie przyjdzie albo nie minie timeout gniazda
# (wtedy TimeoutError). Zły klucz albo zmienione bajty -> crypto.Unintelligible.
def recv(sock: socket.socket, key: str | None = None) -> Message:
    """Receive one framed socket message and parse it into a Message.
    With `key` it is decrypted first (crypto.Unintelligible if that fails)."""
    text = recv_msg(sock)
    return Message.from_text(crypto.decrypt(key, text) if key else text)
