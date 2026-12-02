"""Bounded conditional requests to public HTTPS feed endpoints."""

import http.client
import ipaddress
import re
import socket
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from queue import Empty, Queue
from threading import Thread, Timer
from time import monotonic
from urllib.parse import urlsplit

from .model import InputError

DEFAULT_TIMEOUT = 15.0
DEFAULT_MAX_BYTES = 8 * 1024 * 1024
MAX_CHUNK_LINE = 8192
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


class _InvalidChunk(http.client.HTTPException):
    pass


class _BoundedResponse(http.client.HTTPResponse):
    def _read_next_chunk_size(self):
        # int(..., 16) also accepts a negative sign. Buffered read(-1) bypasses the cap.
        line = self.fp.readline(MAX_CHUNK_LINE + 1)
        if len(line) > MAX_CHUNK_LINE or not line.endswith(b"\r\n"):
            raise _InvalidChunk("invalid feed chunk size")
        size = line[:-2].split(b";", 1)[0]
        if not re.fullmatch(rb"[0-9a-fA-F]{1,16}", size):
            raise _InvalidChunk("invalid feed chunk size")
        return int(size, 16)


class _PinnedConnection(http.client.HTTPSConnection):
    response_class = _BoundedResponse

    def __init__(self, host, port, addresses, deadline):
        super().__init__(host, port=port, timeout=_remaining(deadline))
        self.addresses = addresses
        self.deadline = deadline

    def connect(self):
        # Dial the validated addresses directly and verify TLS against the URL host.
        for family, socktype, proto, _, address in self.addresses:
            remaining = _remaining(self.deadline)
            raw = socket.socket(family, socktype, proto)
            try:
                raw.settimeout(remaining)
                raw.connect(address)
            except OSError as err:
                raw.close()
                last_error = err
                continue
            try:
                raw.settimeout(_remaining(self.deadline))
                self.sock = self._context.wrap_socket(raw, server_hostname=self.host)
            except BaseException:
                raw.close()
                raise
            return
        raise last_error


def _remaining(deadline):
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError("feed request deadline exceeded")
    return remaining


def _connection(host, port, deadline):
    # The system resolver can block independently of the socket timeout.
    resolved = Queue(maxsize=1)

    def lookup():
        try:
            resolved.put(socket.getaddrinfo(host, port, type=socket.SOCK_STREAM))
        except OSError as err:
            resolved.put(err)

    Thread(target=lookup, daemon=True).start()
    try:
        addresses = resolved.get(timeout=_remaining(deadline))
    except Empty as err:
        raise TimeoutError("feed DNS timed out") from err
    if isinstance(addresses, OSError):
        raise addresses
    if not addresses or any(not _public_ip(address[0]) for *_, address in addresses):
        raise InputError("feed DNS must resolve exclusively to public addresses")
    return _PinnedConnection(host, port, addresses, deadline)


def _interrupt(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def fetch(url, *, headers, timeout, max_bytes):
    parsed = https_url(url)
    deadline = monotonic() + timeout
    connection = timer = None
    try:
        connection = _connection(parsed.hostname, parsed.port or 443, deadline)
        connection.connect()
        # Interrupt the underlying socket even when HTTPResponse has taken ownership
        # of its file object. Buffered header and body reads can outlast an idle timeout.
        timer = Timer(_remaining(deadline), _interrupt, args=(connection.sock,))
        timer.daemon = True
        timer.start()
        target = parsed.path or "/"
        if parsed.query:
            target += "?" + parsed.query
        connection.request("GET", target, headers={
            **headers, "Accept": "application/json", "Accept-Encoding": "identity",
            "User-Agent": "amherst-display-minor-hockey-kb/1",
        })
        with connection.getresponse() as response:
            result = _read_response(response, headers, max_bytes)
        _remaining(deadline)
        return result
    except (OSError, http.client.HTTPException, InputError) as err:
        if isinstance(err, TimeoutError) or monotonic() >= deadline:
            raise InputError("feed request deadline exceeded") from err
        if isinstance(err, InputError):
            raise
        if isinstance(err, _InvalidChunk):
            raise InputError(str(err)) from err
        raise InputError(f"feed request failed ({type(err).__name__})") from err
    finally:
        if timer is not None:
            timer.cancel()
        if connection is not None:
            connection.close()


def _read_response(response, headers, max_bytes):
    if response.status == 304:
        if not headers:
            raise InputError("feed returned HTTP 304 without a conditional request")
        return Response(None)
    if response.status != 200:
        raise InputError(f"feed returned HTTP {response.status}")
    if response.getheader("Content-Encoding", "identity").lower() != "identity":
        raise InputError("feed returned an unsupported content encoding")
    transfer_encoding = response.getheader("Transfer-Encoding")
    length = response.getheader("Content-Length")
    if transfer_encoding is not None and (transfer_encoding.lower() != "chunked" or length is not None):
        raise InputError("invalid feed transfer framing")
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
    etag = _validator(response.getheader("ETag"))
    if etag is not None and not re.fullmatch(r'(?:W/)?"[!#-~]*"', etag):
        etag = None
    modified = _validator(response.getheader("Last-Modified"))
    if modified is not None:
        try:
            if parsedate_to_datetime(modified).utcoffset() is None:
                modified = None
        except (ValueError, OverflowError):
            modified = None
    return Response(body, etag, modified)


def _validator(value):
    if value and len(value) <= 1024 and all(32 <= ord(c) < 127 for c in value):
        return value
    return None
