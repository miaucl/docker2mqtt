"""Read exact values from the Docker Engine API.

The output of `docker stats` is rounded to 3 digits, e.g. `16.8GB`, which is too
coarse for counters and rates.
"""

from http.client import HTTPConnection
import json
from os import environ
import socket
from typing import Any
from urllib.parse import quote, urlsplit

from .const import DOCKER_API_TIMEOUT, DOCKER_SOCKET


class UnixHTTPConnection(HTTPConnection):
    """HTTP connection over a unix socket."""

    def __init__(self, path: str, timeout: float) -> None:
        """Initialize the connection to the socket at path."""
        super().__init__("localhost", timeout=timeout)
        self.path = path

    def connect(self) -> None:
        """Connect to the socket."""
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def _connection() -> HTTPConnection:
    """Create a connection to the daemon used by the docker cli."""
    url = urlsplit(environ.get("DOCKER_HOST") or DOCKER_SOCKET)
    if url.scheme == "unix":
        return UnixHTTPConnection(url.path, DOCKER_API_TIMEOUT)
    if url.scheme == "tcp" and url.hostname and not environ.get("DOCKER_TLS_VERIFY"):
        return HTTPConnection(url.hostname, url.port, timeout=DOCKER_API_TIMEOUT)
    raise ValueError(f"Unsupported docker host: {url.scheme}")


def parse_io_bytes(stats: dict[str, Any]) -> dict[str, int]:
    """Sum up the network and block counters of a stats response."""
    networks = (stats.get("networks") or {}).values()
    block = (stats.get("blkio_stats") or {}).get("io_service_bytes_recursive") or []
    return {
        "netinput": sum(network["rx_bytes"] for network in networks),
        "netoutput": sum(network["tx_bytes"] for network in networks),
        "blockinput": sum(e["value"] for e in block if e["op"].lower() == "read"),
        "blockoutput": sum(e["value"] for e in block if e["op"].lower() == "write"),
    }


def get_io_bytes(container: str) -> dict[str, int] | None:
    """Get the network and block counters of a container in bytes.

    Parameters
    ----------
    container
        The name of the container

    Returns
    -------
    dict[str, int] | None
        The counters, or None if the API cannot be reached

    """
    try:
        connection = _connection()
        try:
            connection.request(
                "GET",
                f"/containers/{quote(container)}/stats?stream=false&one-shot=true",
            )
            response = connection.getresponse()
            if response.status != 200:
                return None
            return parse_io_bytes(json.load(response))
        finally:
            connection.close()
    except OSError, ValueError, KeyError, TypeError:
        return None
