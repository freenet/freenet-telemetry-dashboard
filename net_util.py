"""Reading peer addresses out of telemetry, and telling real peers from test ones.

Shared by ws_server.py, backfill_db.py and extract_version_history.py, which
each used to keep their own filter and disagreed about which peers were real.
Also holds the limit on future-dated timestamps they share.
Standard library only, so the scripts can import it cheaply.
"""
import ipaddress
import os
import re
import time
from functools import lru_cache

# How far ahead of this machine's clock a timestamp may be and still count as
# ordinary clock skew. Anything later is a sender with a wrong clock. Such rows
# are never stored, and any already stored are ignored by the "most recent"
# reads and deleted by prune(): those reads sort by timestamp descending, so
# even a few hundred rows dated years ahead fill every slot and push out all
# real history, and an age-based prune alone never reaches them.
MAX_FUTURE_SKEW_NS = 60 * 60 * 1_000_000_000  # 1 hour


def future_limit_ns(now_ns=None):
    """Latest timestamp that is still plausible right now."""
    if now_ns is None:
        now_ns = time.time_ns()
    return now_ns + MAX_FUTURE_SKEW_NS


# Local development only: without this the filter below hides every node a
# developer can run. In production it would let test/CI nodes into the topology.
ALLOW_PRIVATE_IPS = os.environ.get("FREENET_DASHBOARD_ALLOW_PRIVATE_IPS") == "1"

# Peer strings like "PeerId@IP:port (@ location)". IPv4 only: the topology is
# keyed by IPv4 address, and nodes report IPv6 here only as the wildcard [::].
PEER_PATTERN = re.compile(r'(\w+)@(\d+\.\d+\.\d+\.\d+):(\d+)\s*\(@\s*([\d.]+)\)')
# The ID alone, whatever address follows: a node bound to every interface
# describes itself as "PeerId@[::]:port (@ location)".
_PEER_ID_PATTERN = re.compile(r'(\w+)@(?:\[[^\]]*\]|\d+\.\d+\.\d+\.\d+):\d+')


@lru_cache(maxsize=16384)
def _parse_ip(ip):
    """ip_address(ip) with IPv4-mapped IPv6 unwrapped, or None if malformed."""
    try:
        parsed = ipaddress.ip_address(ip)
    except ValueError:
        return None
    return getattr(parsed, "ipv4_mapped", None) or parsed


@lru_cache(maxsize=16384)
def _is_global(ip):
    parsed = _parse_ip(ip)
    return parsed is not None and parsed.is_global and not parsed.is_multicast


def is_public_ip(ip) -> bool:
    """Check if IP is a public (non-test) address."""
    if not isinstance(ip, str):
        return False
    if ALLOW_PRIVATE_IPS:
        return _parse_ip(ip) is not None
    return _is_global(ip)


def addr_host(addr):
    """The host of a "host:port" address field, or None if there is none.

    Dual-stack sockets report IPv4 peers as "[::ffff:1.2.3.4]:port"; those come
    back as plain IPv4, so a peer has one identity however it was reached.
    """
    if not isinstance(addr, str):
        return None
    if addr.startswith("["):
        host = addr[1:].partition("]")[0]
    elif addr.count(":") == 1:
        host = addr.partition(":")[0]
    else:
        host = addr
    parsed = _parse_ip(host)
    return str(parsed) if parsed is not None else (host or None)


def canonical_peer_id(raw: str) -> str:
    """Extract the stable bare ID from an attrs `peer_id` string.

    That attribute is the peer's Display-formatted self-descriptor,
    "ID@IP:PORT (@ LOC)", where IP:PORT is whatever the peer believes its
    own local address is AT THE MOMENT of that specific event, e.g.
    127.0.0.1/0.0.0.0/[::] at startup before it learns its public address, or
    an ephemeral bind for a given stream. That suffix is not stable across
    events for the same peer, so using the raw string as an identity key
    (peer_lifecycle, attrs_peer_id_to_ip, restart detection, ...) silently
    fragments one peer into many never-matching keys. Extract just the ID.
    """
    if not raw:
        return raw
    match = _PEER_ID_PATTERN.search(raw)
    return match.group(1) if match else raw
