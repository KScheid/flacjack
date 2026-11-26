"""
Outbound network security helpers (SSRF & HTTP redirect validation).
Ensures outbound requests and HTTP redirects never reach private LAN,
loopback, CGNAT/Tailscale, or cloud metadata addresses unless explicitly
configured by the operator in EXTRA_MIRRORS.
"""

import asyncio
import ipaddress
import os
import socket
from typing import Any, Iterable, Optional, Set, Union
from urllib.parse import urlparse
import httpx

IPAddress = Union[ipaddress.IPv4Address, ipaddress.IPv6Address]

_LOCAL_HOSTNAMES = {"localhost", "localhost.localdomain"}
_LOCAL_SUFFIXES = (".localhost", ".local", ".lan", ".internal", ".home.arpa", ".ts.net")
_TAILSCALE_NET = ipaddress.ip_network("100.64.0.0/10")


def trusted_mirror_hosts() -> Set[str]:
    """Hostnames/IPs explicitly opted into via EXTRA_MIRRORS by the server owner."""
    extra = os.environ.get("EXTRA_MIRRORS", "")
    hosts: Set[str] = set()
    for raw in extra.split(","):
        u = raw.strip()
        if u:
            h = (urlparse(u).hostname or "").lower().rstrip(".")
            if h:
                hosts.add(h)
    return hosts


def is_public_ip(ip: IPAddress) -> bool:
    """Returns True only for globally routable IPv4/IPv6 addresses (blocks LAN, loopback, CGNAT, link-local)."""
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped is not None:
        ip = mapped
    return ip.is_global and not ip.is_multicast and not (ip in _TAILSCALE_NET)


def is_safe_url_syntax(
    url: Any,
    *,
    blocked_hosts: Optional[Iterable[str]] = None,
    allowed_hosts: Optional[Set[str]] = None,
) -> bool:
    """Validates scheme and rejects private/loopback/local-suffix URLs."""
    if not isinstance(url, str) or not url.startswith(("http://", "https://")):
        return False
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower().rstrip(".")
    if not host:
        return False
    if allowed_hosts and host in allowed_hosts:
        return True
    if blocked_hosts and host in blocked_hosts:
        return False
    if host in _LOCAL_HOSTNAMES or host.endswith(_LOCAL_SUFFIXES):
        return False
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return True
    return is_public_ip(ip)


async def validate_outbound_request(
    request: httpx.Request,
    *,
    allow_trusted_mirrors: bool = False,
) -> None:
    """
    Async httpx request hook invoked on every request AND every redirect hop.
    Prevents redirect-based SSRF and DNS rebinding into private networks.
    """
    url_str = str(request.url)
    allowed = trusted_mirror_hosts() if allow_trusted_mirrors else set()
    if not is_safe_url_syntax(url_str, allowed_hosts=allowed):
        raise httpx.RequestError(f"Blocked unsafe outbound URL: {request.url.host}", request=request)

    host = (request.url.host or "").lower().rstrip(".")
    if host in allowed:
        return

    try:
        ipaddress.ip_address(host)
        return
    except ValueError:
        pass

    try:
        infos = await asyncio.to_thread(
            socket.getaddrinfo, host, request.url.port or 443, type=socket.SOCK_STREAM
        )
    except socket.gaierror:
        return

    for info in infos:
        addr = info[4][0].split("%", 1)[0]
        try:
            ip = ipaddress.ip_address(addr)
        except ValueError:
            continue
        if not is_public_ip(ip):
            raise httpx.RequestError(
                f"Blocked outbound request to non-public resolved IP {addr} ({host})",
                request=request,
            )


async def outbound_hook_public(request: httpx.Request) -> None:
    await validate_outbound_request(request, allow_trusted_mirrors=False)


async def outbound_hook_mirrors(request: httpx.Request) -> None:
    await validate_outbound_request(request, allow_trusted_mirrors=True)
