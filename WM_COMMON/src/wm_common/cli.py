# Pomocnicze funkcje wspólne dla wszystkich aplikacji: argumenty linii poleceń i własny adres IP.
import argparse
import os
import socket


# Zamienia tekst "host:port" na krotkę ("host", port). Podawana jako type= w argparse
# w każdym programie: WM_Central (broker), WM_WS_M (adres Central), WM_WS_E (broker
# i monitor), WM_FO (broker). Wynik trafia potem do km.make_producer/make_consumer
# albo do socket.create_connection. rpartition(":") dzieli po OSTATNIM dwukropku.
# Zły format -> ArgumentTypeError, a argparse wypisuje czytelny błąd.
def host_port(text: str) -> tuple[str, int]:
    """Parse "host:port" into ("host", port). Used as an argparse type."""
    host, sep, port = text.rpartition(":")
    if not sep or not host or not port.isdigit():
        raise argparse.ArgumentTypeError(f"expected HOST:PORT, got {text!r}")
    return host, int(port)


# Adres IP tej maszyny, który trafia do logu audytowego Central (pole "ip" w prośbach FO).
# Najpierw zmienna WM_PUBLIC_IP (w Dockerze kontener widzi tylko swój wewnętrzny adres,
# więc w laboratorium podajemy adres komputera). Inaczej: "połączenie" UDP z dowolnym
# adresem – nic nie jest wysyłane, ale system wybiera kartę sieciową, a getsockname()
# zwraca jej adres. Bez sieci -> "unknown".
def my_ip() -> str:
    """This machine's IP address: $WM_PUBLIC_IP, or the one of the default network card."""
    if ip := os.environ.get("WM_PUBLIC_IP"):
        return ip
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))  # UDP connect sends nothing, it only picks a route
            return s.getsockname()[0]
    except OSError:
        return "unknown"
