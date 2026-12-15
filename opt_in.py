"""Sharing telemetry is opt-in from Freenet 0.2.178 (freenet-core#6516).

Two things follow. The dashboard must say when its counts started to fall, and
it can count joins through our gateways by version, which gateways report for
every joiner whether or not that joiner shares data.
"""
import os
import re
import socket
import threading
import time
from datetime import datetime, timezone

import orjson

# TODO(release 0.2.178): set to the release day, "YYYY-MM-DD", and restart
# freenet-dashboard-ws. Until then the page says the change is coming and draws
# no marker. Set by hand on purpose: version and time in telemetry records are
# self-declared, so inferring the date would let anyone set it.
OPT_IN_DATE = ""


def opt_in_since_ns(text=None):
    text = text or os.environ.get("FREENET_DASHBOARD_OPT_IN_DATE") or OPT_IN_DATE
    if not text:
        return None
    try:
        day = datetime.strptime(text, "%Y-%m-%d")
    except ValueError:
        print(f"Ignoring malformed opt-in date {text!r}", flush=True)
        return None
    return int(day.replace(hour=12, tzinfo=timezone.utc).timestamp() * 1e9)


# (host, port) of the project gateways. Any node can claim to be a gateway and
# peer_id is self-declared, so this narrows the input but does not prove origin.
OUR_GATEWAYS = (("gw1.freenet.org", 31337), ("gw2.freenet.org", 31338),
                ("gw3.freenet.org", 31336))
TRANSPORTS = ("legacy_intro", "native")
LABEL_RE = re.compile(r"(\d{1,3}\.\d{1,3}\.\d{1,5}|older|newer|unknown)\Z")
MAX_CELL = 100_000
# Same ceiling as freenet-core scripts/gateway_joins_below_floor.sh.
MAX_HOUR_TOTAL = 50_000
# Two transports, each at most 64 version labels plus older, newer, unknown.
MAX_LABELS = 67
HOUR_NS = 3600 * 10**9
WINDOW_HOURS = 7 * 24

_HOSTS_TTL_S = 600
_HOSTS_RETRY_S = 30
_resolved = {}  # host -> "ip:port", last good answer
_next_lookup = 0.0


def resolve_gateways():
    global _next_lookup
    wait = _HOSTS_TTL_S
    for host, port in OUR_GATEWAYS:
        try:
            _resolved[host] = f"{socket.gethostbyname(host)}:{port}"
        except OSError:
            wait = _HOSTS_RETRY_S
    _next_lookup = time.monotonic() + wait


def gateway_addresses():
    """Never blocks the event loop once resolve_gateways() has run at startup."""
    global _next_lookup
    if time.monotonic() >= _next_lookup:
        _next_lookup = time.monotonic() + _HOSTS_RETRY_S
        threading.Thread(target=resolve_gateways, daemon=True).start()
    return frozenset(_resolved.values())


def parse_version(text):
    m = re.match(r"(\d+)\.(\d+)\.(\d+)", text or "")
    return tuple(int(x) for x in m.groups()) if m else None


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
        joins = body.get("gateway_joins") if isinstance(body, dict) else None
        if not isinstance(joins, dict) or not isinstance(timestamp_ns, int):
            return
        addr = str(peer_id).partition("@")[2].split(" ")[0]
        if addr not in gateway_addresses():
            return
        now_ns = now_ns or time.time_ns()
        hour = timestamp_ns // HOUR_NS
        if not now_ns // HOUR_NS - WINDOW_HOURS <= hour <= now_ns // HOUR_NS:
            return
        # One report per gateway per hour; the first one wins.
        key = f"{addr}|{hour}"
        if key in self.hours:
            return
        cells = {}
        for transport in TRANSPORTS:
            by_label = joins.get(transport)
            if not isinstance(by_label, dict) or len(by_label) > MAX_LABELS:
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
        total = sum(exact + 4 * small for exact, small in cells.values())
        if not cells or total > MAX_HOUR_TOTAL:
            return
        self.hours[key] = cells
        self._prune(now_ns)
        try:
            db.set_meta(self.META_KEY, orjson.dumps(self.hours).decode())
        except Exception as e:  # must not drop the rest of the log batch
            print(f"Failed to save gateway joins: {e}", flush=True)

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
