"""Loopback guard: refuse any non-loopback interface for multicast."""

from __future__ import annotations

import socket

LOOPBACK_NETS = ("127.0.0.0/8", "::1/128")


def loopback_addresses(addr: str) -> bool:
    try:
        packed = socket.inet_pton(socket.AF_INET6 if ":" in addr else socket.AF_INET, addr)
    except OSError:
        return False
    if ":" in addr:
        return packed == socket.inet_pton(socket.AF_INET6, "::1")
    return packed[0] == 127


def assert_loopback(addr: str) -> str:
    if not loopback_addresses(addr):
        raise ValueError(f"{addr!r} is not a loopback address; this node is local-only")
    return addr


def bind_loopback_socket(port: int, group: str, iface: str) -> socket.socket:
    """Join ``group`` on ``iface`` with delivery restricted to loopback."""
    iface = assert_loopback(iface)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # never accept a routable interface as the multicast egress
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(iface))
    # loop off means senders would not see their own traffic on a real NIC; on
    # loopback we keep it enabled so members on the same host observe each other.
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
    sock.bind(("0.0.0.0", port))
    mreq = socket.inet_aton(group) + socket.inet_aton(iface)
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
    return sock


def make_sender(iface: str) -> socket.socket:
    iface = assert_loopback(iface)
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(iface))
    s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
    s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
    return s
