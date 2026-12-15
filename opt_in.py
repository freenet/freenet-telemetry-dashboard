"""Sharing telemetry is opt-in from Freenet 0.2.178 (freenet-core#6516).

Two things follow. The dashboard must say when its counts started to fall, and
it can count joins through our gateways by version, which gateways report for
every joiner whether or not that joiner shares data.
"""
import os
import re
import socket
import time
from datetime import datetime, timezone

import orjson

OPT_IN_VERSION = (0, 2, 178)
# Optional override, "YYYY-MM-DD". Otherwise the date is the first day that
# FLIP_MIN_PEERS different nodes start up on OPT_IN_VERSION or later.
FLIP_DATE_OVERRIDE = os.environ.get("FREENET_DASHBOARD_OPT_IN_DATE")
FLIP_MIN_PEERS = 3
# Nothing earlier than this can be the release.
FLIP_NOT_BEFORE_NS = int(datetime(2026, 12, 15, tzinfo=timezone.utc).timestamp() * 1e9)

# (host, port) of the project gateways. Any node can claim to be a gateway and
# peer_id is self-declared, so this narrows the input but does not prove origin.
OUR_GATEWAYS = (("gw1.freenet.org", 31337), ("gw2.freenet.org", 31338),
                ("gw3.freenet.org", 31336))
TRANSPORTS = ("legacy_intro", "native")
LABEL_RE = re.compile(r"(\d{1,3}\.\d{1,3}\.\d{1,5}|older|newer|unknown)\Z")
MAX_CELL = 100_000
HOUR_NS = 3600 * 10**9
WINDOW_HOURS = 7 * 24

_HOSTS_TTL_S = 600
_hosts = (0.0, frozenset())


def gateway_addresses():
    global _hosts
    expires, addrs = _hosts
    if time.monotonic() < expires:
        return addrs
    found = set(addrs)
    for host, port in OUR_GATEWAYS:
        try:
            found.add(f"{socket.gethostbyname(host)}:{port}")
        except OSError:
            pass
    _hosts = (time.monotonic() + _HOSTS_TTL_S, frozenset(found))
    return _hosts[1]


def parse_version(text):
    m = re.match(r"(\d+)\.(\d+)\.(\d+)", text or "")
    return tuple(int(x) for x in m.groups()) if m else None


class FlipDate:
    META_KEY = "opt_in_flip_ns"

    def __init__(self):
        self.ns = None
        self._peers = {}
        if FLIP_DATE_OVERRIDE:
            day = datetime.strptime(FLIP_DATE_OVERRIDE, "%Y-%m-%d")
            self.ns = int(day.replace(hour=12, tzinfo=timezone.utc).timestamp() * 1e9)

    def load(self, db):
        saved = db.get_meta(self.META_KEY)
        if saved and not FLIP_DATE_OVERRIDE:
            self.ns = int(saved)

    def observe(self, db, version, peer_id, timestamp_ns):
        parsed = parse_version(version)
        if self.ns is not None or not peer_id or not parsed or parsed < OPT_IN_VERSION:
            return
        if not FLIP_NOT_BEFORE_NS <= timestamp_ns <= time.time_ns() + HOUR_NS:
            return
        self._peers[peer_id] = min(timestamp_ns, self._peers.get(peer_id, timestamp_ns))
        if len(self._peers) >= FLIP_MIN_PEERS:
            self.ns = min(self._peers.values())
            db.set_meta(self.META_KEY, self.ns)


class GatewayJoins:
    """Hourly join counts from our gateways, kept for the last seven days."""

    META_KEY = "gateway_joins"

    def __init__(self):
        self.hours = {}  # "ip:port|hour" -> {label: [exact, small_cells]}

    def load(self, db):
        saved = db.get_meta(self.META_KEY)
        if saved:
            self.hours.update(orjson.loads(saved))

    def observe(self, db, peer_id, body, timestamp_ns, now_ns=None):
        joins = body.get("gateway_joins")
        if not isinstance(joins, dict):
            return
        addr = str(peer_id).partition("@")[2].split(" ")[0]
        if addr not in gateway_addresses():
            return
        now_ns = now_ns or time.time_ns()
        hour = timestamp_ns // HOUR_NS
        if not now_ns // HOUR_NS - WINDOW_HOURS <= hour <= now_ns // HOUR_NS + 1:
            return
        # One report per gateway per hour; the first one wins.
        key = f"{addr}|{hour}"
        if key in self.hours:
            return
        cells = {}
        for transport in TRANSPORTS:
            by_label = joins.get(transport)
            if not isinstance(by_label, dict) or len(by_label) > 67:
                continue
            for label, n in by_label.items():
                if not LABEL_RE.match(label):
                    continue
                cell = cells.get(label, [0, 0])
                if n == "<5":
                    cell[1] += 1
                elif type(n) is int and 0 < n <= MAX_CELL:
                    cell[0] += n
                else:
                    continue
                cells[label] = cell
        if not cells:
            return
        self.hours[key] = cells
        self._prune(now_ns)
        db.set_meta(self.META_KEY, orjson.dumps(self.hours).decode())

    def _prune(self, now_ns):
        oldest = now_ns // HOUR_NS - WINDOW_HOURS
        for key in [k for k in self.hours if int(k.rpartition("|")[2]) < oldest]:
            del self.hours[key]

    def summary(self, now_ns=None):
        self._prune(now_ns or time.time_ns())
        totals = {}
        for cells in self.hours.values():
            for label, (exact, small) in cells.items():
                total = totals.setdefault(label, [0, 0])
                total[0] += exact
                total[1] += small

        def order(label):
            v = parse_version(label)
            return (0, tuple(-x for x in v)) if v else (1, label)

        rows = [{"version": label, "joins": format_count(*totals[label])}
                for label in sorted(totals, key=order)]
        since = min((int(k.rpartition("|")[2]) for k in self.hours), default=None)
        return {"since_ns": None if since is None else since * HOUR_NS, "rows": rows}


def format_count(exact, small):
    """A "<5" cell stands for 1 to 4 joins, so a total with any is a range."""
    if not small:
        return f"{exact:,}"
    if not exact and small == 1:
        return "<5"
    return f"{exact + small:,} to {exact + 4 * small:,}"
