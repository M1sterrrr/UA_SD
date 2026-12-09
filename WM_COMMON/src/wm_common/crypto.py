# Szyfrowanie symetryczne kanału Central <-> stacja (Release 2). Każda stacja dostaje od
# Central WŁASNY klucz; tym samym kluczem obie strony szyfrują i odszyfrowują wiadomości
# (gniazdo monitora i tematy wm.ws.*). Używamy Fernet z biblioteki `cryptography`:
# AES-128 w trybie CBC + podpis HMAC-SHA256. Dzięki podpisowi zły klucz albo zmieniony
# po drodze bajt NIE daje "śmieci", tylko wyraźny błąd -> "Unintelligible messages".
# Wynik szyfrowania to tekst base64 (A-Z a-z 0-9 - _ =): nie zawiera "#", STX ani ETX,
# więc mieści się bez zmian w naszych ramkach i w JSON-ie.
"""Symmetric encryption of the Central <-> station channel (Fernet)."""

import hashlib
import ssl

from cryptography.fernet import Fernet, InvalidToken


# Kontekst TLS klienta (Release 2): sprawdza certyfikat serwera i nazwę hosta. Ufa
# urzędom certyfikacji systemu (prawdziwy HTTPS, np. domena Railway z Registry) ORAZ –
# gdy podano `ca` – naszemu certyfikatowi self-signed (certs/cert.pem: gniazdo Central,
# Registry w Dockerze). Samo ssl.create_default_context(cafile=ca) ufałoby TYLKO plikowi
# `ca`, więc monitor w laboratorium nie mógłby rozmawiać jednocześnie z Registry na
# Railway i z Central przez TCP Proxy. Używają go monitor (Registry + Central) i Central.
def tls_context(ca: str | None = None) -> ssl.SSLContext:
    context = ssl.create_default_context()  # the system's trusted authorities
    if ca:
        context.load_verify_locations(ca)   # + our own self-signed certificate
    return context


# Nasz własny wyjątek: reszta programu nie musi znać biblioteki cryptography,
# łapie tylko Unintelligible ("nie da się zrozumieć tej wiadomości").
class Unintelligible(Exception):
    """A message that can't be decrypted: wrong key, or it was changed on the way."""


# Nowy, losowy klucz (32 bajty zakodowane w base64 -> 44 znaki tekstu). Tworzy go
# tylko Central, osobny dla każdej stacji; nigdy nie jest zapisany w kodzie.
def new_key() -> str:
    return Fernet.generate_key().decode()


# Tekst -> zaszyfrowany tekst (token Fernet). Ten sam tekst daje za każdym razem inny
# wynik (losowy wektor IV), więc podsłuchujący nie widzi nawet powtórzeń.
def encrypt(key: str, text: str) -> str:
    """encrypt(key, "PING#WS2") -> "gAAAAAB..." """
    return Fernet(key.encode()).encrypt(text.encode()).decode()


# Zaszyfrowany tekst -> oryginał. Zły klucz, uszkodzony token albo zły format klucza
# -> Unintelligible.
def decrypt(key: str, token: str) -> str:
    """The reverse of encrypt(). Raises Unintelligible if it can't be decrypted."""
    try:
        return Fernet(key.encode()).decrypt(token.encode()).decode()
    except (InvalidToken, ValueError) as e:  # ValueError: the key itself is malformed
        raise Unintelligible("message can't be decrypted with this key") from e


# "Odcisk" klucza: pierwsze 8 znaków jego skrótu SHA-256. Pokazujemy go zamiast klucza
# (dashboard, terminal monitora i silnika), żeby było widać, że WS2 i WS3 mają różne klucze
# i że silnik dostał ten sam klucz, który wydał Central – ze skrótu klucza nie da się odtworzyć.
def fingerprint(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()[:8]
