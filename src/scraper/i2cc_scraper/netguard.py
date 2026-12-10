"""Validate crawl start URLs and connect guarded HTTP requests to public addresses."""
import ipaddress
import socket
import sys
from typing import Optional
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.connection import HTTPConnection, HTTPSConnection
from urllib3.connectionpool import HTTPConnectionPool, HTTPSConnectionPool
from urllib3.exceptions import ConnectTimeoutError, NewConnectionError

from . import config as config_module
from .config import Config
from .url_classifier import is_youtube_host


class UnsafeURLError(requests.exceptions.InvalidURL):
    """A URL that must not be fetched. A RequestException (and ValueError), so callers that
    already handle bad URLs handle this too."""


def validate_start_url(url: str, config: Optional[Config] = None) -> str:
    """Return url if it may be crawled, else raise UnsafeURLError. YouTube never may: a video
    link is downloaded instead (see classify_url), and its other pages aren't read."""
    config = config or config_module.default()
    parsed = urlparse(url)
    if parsed.scheme not in ('http', 'https'):
        raise UnsafeURLError(f'Only http(s) URLs can be crawled: {url}')
    host = (parsed.hostname or '').lower().rstrip('.')
    if not host:
        raise UnsafeURLError(f'No host in URL: {url}')
    if is_youtube_host(url):
        raise UnsafeURLError(
            'YouTube pages are never crawled -- only a single video can be fetched. Give the '
            "video's own link (https://www.youtube.com/watch?v=<id>), not a playlist, channel, "
            f'search or home page: {url}')
    if config.allowed_start_domains and not domain_allowed(host, config.allowed_start_domains):
        raise UnsafeURLError(f'{host} is not an allowed domain '
                             f'(allowed: {", ".join(config.allowed_start_domains)})')
    if config.block_private_addresses:
        check_host(host)
    return url


def domain_allowed(host: str, domains: tuple[str, ...] | list[str] | set[str]) -> bool:
    """True if host is one of domains or a subdomain of one ('www.internet2.edu' for
    'internet2.edu'), ignoring a leading 'www.' on either."""
    host = host.lower().rstrip('.').removeprefix('www.')
    for domain in domains:
        domain = domain.lower().rstrip('.').removeprefix('www.')
        if host == domain or host.endswith('.' + domain):
            return True
    return False


def check_host(host: str) -> None:
    try:
        _public_addresses(host)
    except _UnsafePeer as exc:
        raise UnsafeURLError(str(exc)) from exc


class _UnsafePeer(ValueError):
    """Keep destination rejections out of urllib3's I/O retry handling."""


def _public_addresses(host: str) -> list[ipaddress.IPv4Address | ipaddress.IPv6Address]:
    host = host.strip('[]')
    try:
        addresses = [ipaddress.ip_address(host)]
    except ValueError:
        try:
            addresses = [ipaddress.ip_address(info[4][0]) for info in _resolve(host)]
        except (OSError, ValueError) as exc:
            raise _UnsafePeer(f'Could not resolve a public address for {host}') from exc
    if not addresses:
        raise _UnsafePeer(f'Could not resolve a public address for {host}')
    public = []
    for address in addresses:
        if isinstance(address, ipaddress.IPv6Address) and address.scope_id is None:
            address = address.ipv4_mapped or address
        private_ipv6 = isinstance(address, ipaddress.IPv6Address) and (
            address.scope_id is not None or address.is_site_local)
        if private_ipv6 or not address.is_global or address.is_multicast or address.is_reserved:
            raise _UnsafePeer(f'{host} is a private or internal address ({address}); '
                              'refusing to connect')
        public.append(address)
    return list(dict.fromkeys(public))


def _resolve(host: str) -> list:
    return socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)


class _PublicConnection:
    def _new_conn(self) -> socket.socket:
        addresses = _public_addresses(self._dns_host)
        sys.audit('http.client.connect', self, self.host, self.port)
        last_error = None
        for address in addresses:
            family = socket.AF_INET if address.version == 4 else socket.AF_INET6
            sock = None
            try:
                sock = socket.socket(family, socket.SOCK_STREAM)
                for option in self.socket_options or ():
                    sock.setsockopt(*option)
                sock.settimeout(self.timeout)
                if self.source_address:
                    sock.bind(self.source_address)
                sock.connect((str(address), self.port))
                return sock
            except OSError as exc:
                if sock is not None:
                    sock.close()
                last_error = exc
        if isinstance(last_error, TimeoutError):
            raise ConnectTimeoutError(self, f'Connection to {self.host} timed out') from last_error
        raise NewConnectionError(
            self, f'Failed to connect to {self.host}: {last_error}') from last_error


class _PublicHTTPConnection(_PublicConnection, HTTPConnection):
    pass


class _PublicHTTPSConnection(_PublicConnection, HTTPSConnection):
    pass


class _PublicHTTPPool(HTTPConnectionPool):
    ConnectionCls = _PublicHTTPConnection


class _PublicHTTPSPool(HTTPSConnectionPool):
    ConnectionCls = _PublicHTTPSConnection


class GuardedAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        super().init_poolmanager(*args, **kwargs)
        self.poolmanager.pool_classes_by_scheme = {
            'http': _PublicHTTPPool, 'https': _PublicHTTPSPool,
        }

    def proxy_manager_for(self, proxy, **proxy_kwargs):
        raise UnsafeURLError('Proxies are unavailable in guarded mode')

    def send(self, request, *args, **kwargs):
        try:
            return super().send(request, *args, **kwargs)
        except _UnsafePeer as exc:
            raise UnsafeURLError(str(exc), request=request) from exc
