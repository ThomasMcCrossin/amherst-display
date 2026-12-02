"""Bounded conditional requests to public HTTPS feed endpoints."""

import http.client
import ipaddress
import re
import socket
from dataclasses import dataclass
from time import monotonic
from urllib.parse import urlsplit

from .model import InputError

DEFAULT_TIMEOUT = 15.0
DEFAULT_MAX_BYTES = 8 * 1024 * 1024
DOMAIN = re.compile(r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+"
                    r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", re.ASCII)
IPV6_PUBLIC = ipaddress.ip_network("2000::/3")
IPV6_TRANSITION = (ipaddress.ip_network("2002::/16"), ipaddress.ip_network("2001::/32"))


@dataclass(frozen=True)
class Response:
    body: bytes | None
    etag: str | None = None
    last_modified: str | None = None


def _public_ip(host):
    ip = ipaddress.ip_address(host)
    return (ip.is_global and not ip.is_reserved and not ip.is_multicast
            and (ip.version == 4
                 or (ip in IPV6_PUBLIC and not any(ip in prefix for prefix in IPV6_TRANSITION))))


def https_url(url):
    """Validate endpoint syntax and reject local hostnames and nonpublic IP literals."""
    if not isinstance(url, str) or any(not 33 <= ord(c) <= 126 or c == "\\" for c in url):
        raise InputError("URL must be ASCII HTTPS without spaces or backslashes")
    try:
        parsed = urlsplit(url)
        host = parsed.hostname
        port = parsed.port
    except ValueError as err:
        raise InputError("invalid HTTPS URL") from err
    if (parsed.scheme != "https" or not host or "%" in host or parsed.username is not None
            or "#" in url or port == 0 or parsed.netloc.endswith(":")):
        raise InputError("URL must be HTTPS without credentials or a fragment")
    try:
        public = _public_ip(host)
    except ValueError:
        name = host.removesuffix(".")
        public = not parsed.netloc.startswith("[") and len(name) <= 253 and DOMAIN.fullmatch(name) and not name.endswith(".localhost")
    if not public:
        raise InputError("URL must use a public host")
    return parsed


class _PinnedConnection(http.client.HTTPSConnection):
    def __init__(self, host, port, addresses, timeout):
        super().__init__(host, port=port, timeout=timeout)
        self.addresses = addresses

    def connect(self):
        # Dial the validated addresses directly and verify TLS against the URL host.
        deadline = monotonic() + self.timeout
        for family, socktype, proto, _, address in self.addresses:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("feed connection timed out")
            raw = socket.socket(family, socktype, proto)
            try:
                raw.settimeout(remaining)
                raw.connect(address)
            except OSError as err:
                raw.close()
                last_error = err
                continue
            try:
                self.sock = self._context.wrap_socket(raw, server_hostname=self.host)
            except BaseException:
                raw.close()
                raise
            return
        raise last_error


def _connection(host, port, timeout):
    addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    if not addresses or any(not _public_ip(address[0]) for *_, address in addresses):
        raise InputError("feed DNS must resolve exclusively to public addresses")
    return _PinnedConnection(host, port, addresses, timeout)


def fetch(url, *, headers, timeout, max_bytes):
    parsed = https_url(url)
    connection = None
    try:
        connection = _connection(parsed.hostname, parsed.port or 443, timeout)
        target = parsed.path or "/"
        if parsed.query:
            target += "?" + parsed.query
        connection.request("GET", target, headers={
            **headers, "Accept": "application/json", "Accept-Encoding": "identity",
            "User-Agent": "amherst-display-minor-hockey-kb/1",
        })
        response = connection.getresponse()
        if response.status == 304:
            if not headers:
                raise InputError("feed returned HTTP 304 without a conditional request")
            return Response(None)
        if response.status != 200:
            raise InputError(f"feed returned HTTP {response.status}")
        if response.getheader("Content-Encoding", "identity").lower() != "identity":
            raise InputError("feed returned an unsupported content encoding")
        length = response.getheader("Content-Length")
        if length is not None:
            if not re.fullmatch(r"[0-9]{1,18}", length):
                raise InputError("invalid feed Content-Length")
            length = int(length)
            if length > max_bytes:
                raise InputError("feed exceeds the response size limit")
        body = response.read(max_bytes + 1)
        if len(body) > max_bytes:
            raise InputError("feed exceeds the response size limit")
        if length is not None and len(body) != length:
            raise InputError("feed response body length did not match Content-Length")
        etag, modified = (response.getheader(name) for name in ("ETag", "Last-Modified"))
        # Only persist safe, bounded header values for later requests.
        return Response(body, *(_validator(value) for value in (etag, modified)))
    except (OSError, http.client.HTTPException) as err:
        raise InputError(f"feed request failed ({type(err).__name__})") from err
    finally:
        if connection is not None:
            connection.close()


def _validator(value):
    if value and len(value) <= 1024 and all(32 <= ord(c) < 127 for c in value):
        return value
    return None
