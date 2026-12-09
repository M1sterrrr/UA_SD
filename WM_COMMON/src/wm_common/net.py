# Pomocnicze funkcje sieciowe dla serwerów (Release 2, wdrożenie na Railway).
# Sieć prywatna Railway (np. kafka.railway.internal) może działać tylko po IPv6, a lokalnie
# i w laboratorium używamy IPv4. Dlatego serwery nasłuchują na "::" z wyłączonym
# IPV6_V6ONLY ("dual stack"): jedno gniazdo przyjmuje połączenia IPv6 i IPv4. Klient IPv4
# widziany jest wtedy jako "::ffff:1.2.3.4" – unmap() zamienia to z powrotem na "1.2.3.4",
# żeby log audytowy pokazywał zwykłe adresy.
"""Server sockets that accept IPv4 and IPv6, and PEM files given in environment variables."""
import os
import socket
import tempfile
from http.server import ThreadingHTTPServer

IPV4_MAPPED = "::ffff:"


# "::ffff:192.168.1.20" -> "192.168.1.20"; inne adresy bez zmian.
def unmap(ip: str) -> str:
    return ip.removeprefix(IPV4_MAPPED)


# Gniazdo TCP nasłuchujące na `port` na wszystkich adresach IPv6 i IPv4 (gdy system to
# umie; inaczej tylko IPv4). create_server ustawia też SO_REUSEADDR i woła listen().
# Używa go serwer gniazd Central (port 5500).
def listen_socket(port: int) -> socket.socket:
    if socket.has_dualstack_ipv6():
        return socket.create_server(("::", port), family=socket.AF_INET6,
                                    dualstack_ipv6=True)
    return socket.create_server(("0.0.0.0", port))


# ThreadingHTTPServer (każde żądanie w osobnym wątku) nasłuchujący na IPv6 i IPv4.
# Tworzy się go jak zwykły: DualStackHTTPServer(("::", port), Handler). Używają go
# dashboard Central, API_Central i WM_Registry. client_address[0] jest już "odmapowany".
class DualStackHTTPServer(ThreadingHTTPServer):
    address_family = socket.AF_INET6

    def server_bind(self) -> None:
        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)  # IPv4 too
        super().server_bind()

    def get_request(self):
        conn, address = super().get_request()
        return conn, (unmap(address[0]), *address[1:])


# Ścieżka pliku PEM (certyfikat albo klucz TLS) ze zmiennej `name`, np. WM_TLS_CERT.
# Na Railway nie da się dołożyć pliku do kontenera, więc zamiast ścieżki można podać
# CAŁĄ zawartość PEM w zmiennej `name`_PEM (np. WM_TLS_CERT_PEM, wieloliniowa wartość;
# "\n" też działa). Zapisujemy ją wtedy do pliku tymczasowego dostępnego tylko dla nas
# (mkstemp tworzy go z prawami 600) i zwracamy jego ścieżkę. Brak obu -> None.
def pem_file(name: str) -> str | None:
    if path := os.environ.get(name):
        return path
    content = os.environ.get(f"{name}_PEM")
    if not content:
        return None
    fd, path = tempfile.mkstemp(suffix=".pem")
    with os.fdopen(fd, "w") as f:
        f.write(content.replace("\\n", "\n").strip() + "\n")
    return path
