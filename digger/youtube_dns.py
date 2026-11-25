"""Opt-in encrypted DNS for YouTube requests that run in Fetcher's network threads."""
from __future__ import annotations

import http.client
import ipaddress
import json
import socket
import ssl
import threading
import time
from contextlib import contextmanager
from urllib.parse import urlencode


_DOMAINS = ("youtube.com", "googlevideo.com", "youtubei.googleapis.com", "ytimg.com")
_DNS_SERVERS = ("8.8.8.8", "8.8.4.4")
_thread = threading.local()
_lock = threading.Lock()
_users = 0
_system_lookup = socket.getaddrinfo


class _GoogleDNSConnection(http.client.HTTPSConnection):
    def __init__(self, address):
        super().__init__("dns.google", timeout=4)
        self.address = address

    def connect(self):
        # Bootstrap with a numeric address, retaining dns.google for SNI and certificate checks.
        sock = socket.create_connection((self.address, 443), timeout=self.timeout)
        try:
            self.sock = ssl.create_default_context().wrap_socket(sock, server_hostname=self.host)
        except BaseException:
            sock.close()
            raise


def _query(host, record_type):
    path = "/resolve?" + urlencode({"name": host, "type": record_type})
    for address in _DNS_SERVERS:
        conn = _GoogleDNSConnection(address)
        try:
            conn.request("GET", path, headers={"Accept": "application/dns-json"})
            response = conn.getresponse()
            if response.status != 200:
                raise OSError(f"HTTP {response.status}")
            return json.loads(response.read(65536))
        except (OSError, http.client.HTTPException, ValueError) as error:
            last_error = error
        finally:
            conn.close()
    raise socket.gaierror(socket.EAI_AGAIN, f"Google DoH: {last_error}")


class YouTubeDNS:
    def __init__(self):
        self._cache = {}
        self._lock = threading.Lock()

    def _addresses(self, host, record_type):
        key = host, record_type
        with self._lock:
            expires, addresses = self._cache.get(key, (0, ()))
            if time.monotonic() < expires:
                return addresses
        reply = _query(host, record_type)
        if reply.get("Status") not in (0, 3):
            raise socket.gaierror(socket.EAI_AGAIN, f"Google DoH status {reply.get('Status')}")
        addresses, ttls = [], []
        for answer in reply.get("Answer", []):
            if answer.get("type") in (5, record_type):
                ttls.append(answer["TTL"])
            if answer.get("type") == record_type:
                try:
                    ip = ipaddress.ip_address(answer["data"])
                except ValueError:
                    continue
                if ip.version == (4 if record_type == 1 else 6) and ip.is_global:
                    addresses.append(str(ip))
        with self._lock:
            self._cache[key] = time.monotonic() + min(ttls or [30]), addresses
        return addresses

    def lookup(self, host, port, family, socktype, proto, flags):
        try:
            # Prefer IPv4 on a dual-stack request. Explicit IPv6 lookups still use AAAA.
            addresses = self._addresses(host, 1) if family != socket.AF_INET6 else []
            if not addresses and family != socket.AF_INET:
                addresses = self._addresses(host, 28)
            if not addresses:
                raise socket.gaierror(socket.EAI_NONAME, "no public address in Google DoH")
            return [result for ip in addresses for result in
                    _system_lookup(ip, port, family, socktype, proto, flags | socket.AI_NUMERICHOST)]
        except socket.gaierror as error:
            raise socket.gaierror(error.errno, f"Failed to resolve {host} ({error.strerror})") from error


def _getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    resolver = getattr(_thread, "resolver", None)
    if resolver and isinstance(host, str) and not flags & socket.AI_NUMERICHOST:
        name = host.lower().rstrip(".")
        if any(name == domain or name.endswith("." + domain) for domain in _DOMAINS):
            return resolver.lookup(name, port, family, type, proto, flags)
    return _system_lookup(host, port, family, type, proto, flags)


@contextmanager
def use_youtube_dns(resolver):
    """Route only this thread's YouTube lookups through DoH, even when requests overlap."""
    global _users, _system_lookup
    if resolver is None:
        yield
        return
    previous = getattr(_thread, "resolver", None)
    with _lock:
        if not _users:
            _system_lookup = socket.getaddrinfo
            socket.getaddrinfo = _getaddrinfo
        _users += 1
    _thread.resolver = resolver
    try:
        yield
    finally:
        _thread.resolver = previous
        with _lock:
            _users -= 1
            if not _users:
                socket.getaddrinfo = _system_lookup
