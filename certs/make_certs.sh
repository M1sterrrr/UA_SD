#!/bin/sh
# Tworzy certyfikat TLS "self-signed" (podpisany sam przez siebie) dla WM_Registry (HTTPS)
# i – od M7 – dla gniazda Central:5500. Wynik w tym katalogu:
#   cert.pem – certyfikat (publiczny): serwer go pokazuje, klient (--ca) mu ufa,
#   key.pem  – klucz prywatny serwera: tylko dla serwera, NIGDY do gita (.gitignore).
# Certyfikat jest ważny dla nazw localhost, registry, central (nazwy w docker compose)
# i 127.0.0.1. Inne adresy (np. IP komputera w laboratorium) dopisujemy jako argumenty:
#   ./certs/make_certs.sh IP:192.168.1.20 DNS:moj-komputer.local
# Klient sprawdza, czy adres, pod który się łączy, jest na tej liście (subjectAltName).
set -e
cd "$(dirname "$0")"

SAN="DNS:localhost,DNS:registry,DNS:central,IP:127.0.0.1"
for name in "$@"; do
    SAN="$SAN,$name"
done

# -x509: od razu certyfikat (nie prośba do urzędu certyfikacji), -nodes: klucz bez hasła
# (serwer startuje bez pytania o hasło), rsa:2048, ważny 365 dni.
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
    -keyout key.pem -out cert.pem \
    -subj "/CN=WaterManagement UA_SD" \
    -addext "subjectAltName=$SAN"
chmod 600 key.pem

echo "created $(pwd)/cert.pem and key.pem for: $SAN"
