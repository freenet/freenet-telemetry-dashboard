"""Which addresses count as a real peer, and what happens to the rest.

The server, the backfill and the version-history script each had their own
filter. The prefix-based ones hid public 172.* hosts (172.56/13 is T-Mobile,
172.64/13 is Cloudflare) and let carrier-grade NAT and link-local through.
"""
import json
import sqlite3
import time

import orjson
import pytest

import backfill_db
import extract_version_history
import ws_server
from conftest import make_record
from telemetry_db import SCHEMA_INDEXES

PUBLIC = [
    "8.8.8.8", "172.15.0.1", "172.32.0.1", "172.56.1.2", "172.0.0.1",
    "172.255.0.1", "192.167.1.1", "100.63.0.1", "100.128.0.1",
    "2606:4700:4700::1111", "::ffff:8.8.8.8",
]
NOT_PUBLIC = [
    None, "", "localhost", "[", "999.1.1.1", "127.0.0.1", "0.0.0.0", "10.0.0.5",
    "172.16.0.1", "172.17.0.2", "172.31.255.255", "192.168.1.5",
    "100.64.0.1", "100.127.0.1", "169.254.1.1", "224.0.1.1", "::", "::1",
    "fe80::1", "fd00::1", "::ffff:192.168.1.5",
]
MODULES = [ws_server, backfill_db, extract_version_history]


@pytest.mark.parametrize("module", MODULES, ids=lambda m: m.__name__)
def test_public_and_non_public_addresses(module):
    assert [ip for ip in PUBLIC if not module.is_public_ip(ip)] == []
    assert [ip for ip in NOT_PUBLIC if module.is_public_ip(ip)] == []


def test_local_development_switch_accepts_private_addresses(monkeypatch):
    import net_util
    monkeypatch.setattr(net_util, "ALLOW_PRIVATE_IPS", True)
    assert ws_server.is_public_ip("127.0.0.1")
    assert ws_server.is_public_ip("172.17.0.2")
    assert not ws_server.is_public_ip("localhost")
    assert not ws_server.is_public_ip(None)


@pytest.mark.parametrize("addr, host", [
    ("8.8.8.8:31337", "8.8.8.8"),
    ("8.8.8.8", "8.8.8.8"),
    ("[2606:4700:4700::1111]:31337", "2606:4700:4700::1111"),
    ("2606:4700:4700::1111", "2606:4700:4700::1111"),
    # A dual-stack socket reports IPv4 peers this way. Same host, same peer.
    ("[::ffff:8.8.8.8]:31337", "8.8.8.8"),
    ("localhost:80", "localhost"),
    ("", None),
    (None, None),
    (7, None),
])
def test_addr_host(addr, host):
    from net_util import addr_host
    assert addr_host(addr) == host


def test_a_public_172_peer_reaches_the_topology(srv):
    now = time.time_ns()
    srv.process_record(make_record("put_request", now, peer="172.56.1.2"), store_history=False)
    srv.process_record(make_record("put_request", now, peer="172.17.0.2"), store_history=False)
    srv.process_record(make_record("put_request", now, peer="100.64.0.9"), store_history=False)
    assert set(srv.peers) == {"172.56.1.2"}


def test_a_dual_stack_transfer_is_credited_to_its_ipv4_peer(srv):
    """`split(":")[0]` turned every such address into "[", one phantom peer."""
    srv.transfer_events.clear()
    srv.process_record({
        "timeUnixNano": "1000",
        "attributes": [{"key": "event_type", "value": {"stringValue": "transfer_completed"}}],
        "body": {"stringValue": orjson.dumps(
            {"peer_addr": "[::ffff:8.8.8.8]:31337", "direction": "Send"}).decode()},
    }, store_history=False)
    (event,) = srv.transfer_events
    srv.transfer_events.clear()
    assert event["peer_id"] == srv.anonymize_ip("8.8.8.8")


# ── resource_utilization ──

@pytest.fixture
def resources(srv):
    srv.peer_resources.clear()
    yield srv
    srv.peer_resources.clear()


def resource_record(ts, peer_id, rss=1000):
    return {
        "timeUnixNano": str(ts),
        "attributes": [
            {"key": "event_type", "value": {"stringValue": "resource_utilization"}},
            {"key": "peer_id", "value": {"stringValue": peer_id}},
        ],
        "body": {"stringValue": orjson.dumps({"memory_rss_bytes": rss}).decode()},
    }


@pytest.mark.parametrize("known_by", ["attrs_peer_id_to_ip", "peer_id_to_ip"])
@pytest.mark.parametrize("reported", [
    "NatPeer@192.168.1.5:31337 (@ 0.42)",
    "NatPeer@0.0.0.0:31337 (@ 0.42)",
    # The usual form in production: bound to every interface, dual-stack.
    "NatPeer@[::]:31337 (@ 0.42)",
    "NatPeer",
])
def test_a_natted_peer_is_shown_at_its_known_public_ip(resources, known_by, reported):
    srv = resources
    getattr(srv, known_by)["NatPeer"] = "8.8.4.4"
    srv.peers["8.8.4.4"] = {"location": 0.77}
    msg = srv.process_record(resource_record(time.time_ns(), reported), store_history=False)
    anon = srv.anonymize_ip("8.8.4.4")
    assert msg["type"] == "resource"
    assert (msg["peer"], msg["peer_id"]) == (anon, "NatPeer")
    assert msg["ip_hash"] == srv.ip_hash("8.8.4.4")
    # A location is derived from the address, so a private one's is meaningless.
    assert msg["location"] == 0.77
    assert set(srv.peer_resources) == {anon}


def peer_record(ts, event_type, peer_id, **body):
    record = resource_record(ts, peer_id)
    record["attributes"][0]["value"]["stringValue"] = event_type
    record["body"]["stringValue"] = orjson.dumps(body).decode()
    return record


@pytest.mark.parametrize("remote", ["8.8.8.8:31337", "[::ffff:8.8.8.8]:31337"])
def test_a_disconnect_does_not_give_the_reporter_the_other_ends_ip(resources, remote):
    """from_peer_addr is the peer that went away. Read as the sender's own, it
    put the sender's figures on that peer's row, and let test nodes in."""
    srv = resources
    now = time.time_ns()
    gw, nat = "Gw@8.8.8.8:31337 (@ 0.1)", "Nat@[::]:31337 (@ 0.9)"

    def feed(*args, **body):
        return srv.process_record(peer_record(*args, **body), store_history=False)

    feed(now, "connect_connected", gw, this_peer=gw, connected_peer="Nat@9.9.9.9:31337 (@ 0.2)")
    assert frozenset({"8.8.8.8", "9.9.9.9"}) in srv.connections
    feed(now + 1, "resource_utilization", gw, memory_rss_bytes=111)
    feed(now + 2, "disconnect", nat, from_peer_addr=remote)
    feed(now + 3, "disconnect", "CI@172.17.0.2:31337 (@ 0.3)", from_peer_addr=remote)

    msg = feed(now + 4, "resource_utilization", nat, memory_rss_bytes=999)
    assert msg["peer"] == srv.anonymize_ip("9.9.9.9")
    assert feed(now + 5, "resource_utilization", "CI@172.17.0.2:31337 (@ 0.3)",
                memory_rss_bytes=5) is None
    sent = {
        peer: r["memory_rss_bytes"]
        for peer, r in srv.get_network_state()["peer_resources"].items()}
    assert sent == {srv.anonymize_ip("8.8.8.8"): 111, srv.anonymize_ip("9.9.9.9"): 999}


@pytest.mark.parametrize("reporter", [
    "A@8.8.8.8:31337 (@ 0.1)", "A@[::]:31337 (@ 0.7)", "A@192.168.1.5:31337 (@ 0.7)", "A"])
@pytest.mark.parametrize("known_by", ["attrs_peer_id_to_ip", "peer_id_to_ip"])
def test_a_disconnect_removes_the_edge(srv, known_by, reporter):
    """The reporter's IP was overwritten with the other end's, so both ends of
    the edge looked the same and it was never found. The removal has to reach
    open browsers too, though a disconnect has no `this_peer` to show."""
    now = time.time_ns()
    a, b = "A@8.8.8.8:31337 (@ 0.1)", "B@9.9.9.9:31337 (@ 0.2)"
    srv.process_record(
        peer_record(now, "connect_connected", a, this_peer=a, connected_peer=b), store_history=False)
    assert srv.connections
    for name in {"attrs_peer_id_to_ip", "peer_id_to_ip"} - {known_by}:
        getattr(srv, name).clear()

    def disconnect(ts):
        return srv.process_record(
            peer_record(ts, "disconnect", reporter, from_peer_addr="9.9.9.9:31337"))

    msg = disconnect(now + 1)
    assert srv.connections == {}
    assert srv.peers["8.8.8.8"]["connections"] == set()
    anon_a, anon_b = srv.anonymize_ip("8.8.8.8"), srv.anonymize_ip("9.9.9.9")
    assert msg["disconnection"] == (anon_a, anon_b)
    assert (msg["event_type"], msg["peer_id"], msg["location"]) == ("disconnect", anon_a, 0.1)
    assert msg["event_type"] in srv.REALTIME_EVENT_TYPES
    # One that removes nothing is not shown, and neither goes into the history.
    assert disconnect(now + 2) is None
    assert not srv.event_history


def test_a_silent_peer_known_only_by_its_attribute_stops_counting_as_live(srv):
    """It is in no other peer's reports, so it never gets into `peers`, and
    cleanup went only by the addresses there."""
    now, limit = time.time_ns(), srv.STALE_PEER_THRESHOLD_NS
    for pid, ip, last_heard in (("Gone", "8.8.8.8", now - limit - 10**9), ("Here", "9.9.9.9", now)):
        attr = f"{pid}@{ip}:31337 (@ 0.1)"
        srv.process_record(peer_record(now - 2 * limit, "peer_startup", attr, version="1"))
        srv.process_record(peer_record(now - 2 * limit, "disconnect", attr, from_peer_addr="1.1.1.1:1"))
        # Any later event counts, also one that names no address.
        srv.process_record(peer_record(last_heard, "router_snapshot", pid))
    # Its first event counts too.
    srv.process_record(peer_record(now, "peer_startup", "New@1.1.1.1:31337 (@ 0.1)", version="1"))
    assert srv.peers == {}
    assert srv.get_network_state()["peer_lifecycle"]["active_count"] == 3

    removed_peers, removed_connections, gone = srv.cleanup_stale_peers()
    assert (removed_peers, removed_connections, gone) == ([], [], {"Gone"})
    assert srv.get_network_state()["peer_lifecycle"]["active_count"] == 2
    assert set(srv.attrs_peer_id_to_ip) == set(srv.attrs_peer_last_heard) == {"Here", "New"}
    assert set(srv.peer_lifecycle) == {"Here", "New"}


def test_a_peers_own_public_address_is_remembered(resources):
    """Once a peer has learned its address it reports it; it may later restart
    its description from the wildcard bind."""
    srv = resources
    now = time.time_ns()
    srv.process_record(peer_record(now, "disconnect", "P@8.8.8.8:31337 (@ 0.1)",
                                   from_peer_addr="9.9.9.9:31337"), store_history=False)
    msg = srv.process_record(resource_record(now, "P@[::]:31337 (@ 0.4)"), store_history=False)
    assert msg["peer"] == srv.anonymize_ip("8.8.8.8")


def test_a_public_reporter_needs_no_lookup(resources):
    srv = resources
    srv.peer_id_to_ip["P"] = "9.9.9.9"
    msg = srv.process_record(
        resource_record(time.time_ns(), "P@8.8.8.8:31337 (@ 0.25)"), store_history=False)
    assert msg["peer"] == srv.anonymize_ip("8.8.8.8")
    assert msg["location"] == 0.25


@pytest.mark.parametrize("reported", [
    "Stranger@192.168.1.5:31337 (@ 0.42)", "Stranger@[::]:31337 (@ 0.42)", "Stranger", ""])
def test_a_private_peer_with_no_known_public_ip_stays_out(resources, reported):
    srv = resources
    assert srv.process_record(
        resource_record(time.time_ns(), reported), store_history=False) is None
    assert srv.peer_resources == {}


def test_an_older_resource_sample_does_not_replace_a_newer_one(resources):
    srv = resources
    now = time.time_ns()
    peer = "P@8.8.8.8:31337 (@ 0.25)"
    assert srv.process_record(resource_record(now, peer, rss=2), store_history=False)
    assert srv.process_record(resource_record(now - 1, peer, rss=1), store_history=False) is None
    assert srv.process_record(resource_record(now, peer, rss=1), store_history=False) is None
    (sample,) = srv.peer_resources.values()
    assert sample["memory_rss_bytes"] == 2
    assert srv.process_record(resource_record(now + 1, peer, rss=3), store_history=False)
    (sample,) = srv.peer_resources.values()
    assert sample["memory_rss_bytes"] == 3


def test_a_resource_sample_with_an_impossible_time_is_dropped(resources):
    srv = resources
    now = time.time_ns()
    peer = "P@8.8.8.8:31337 (@ 0.25)"
    minute = 60 * 1_000_000_000
    for ts in (now + srv.METRICS_MAX_FUTURE_SKEW_NS + minute, 0, now - 25 * 60 * minute):
        assert srv.process_record(resource_record(ts, peer), store_history=False) is None
    assert srv.peer_resources == {}
    assert srv._future_skew_drops == 1
    # Nothing was left behind that would shut out an honest sample.
    assert srv.process_record(resource_record(now, peer), store_history=False)


def test_canonical_peer_id_ignores_an_ipv6_suffix(srv):
    """Left whole, the string never matched the bare IDs other peers report."""
    for raw in ("Abc@[::]:31337 (@ 0.5)", "Abc@[::1]:1 (@ 0)", "Abc@1.2.3.4:1 (@ 0.5)", "Abc"):
        assert srv.canonical_peer_id(raw) == "Abc"
        assert extract_version_history.canonical_peer_id(raw) == "Abc"


# ── backfill_db ──

def write_log(path, records):
    path.write_bytes(orjson.dumps(
        {"resourceLogs": [{"scopeLogs": [{"logRecords": records}]}]}) + b"\n")


def run_backfill(tmp_path, monkeypatch, records):
    log, db = tmp_path / "logs.jsonl", tmp_path / "backfill.db"
    write_log(log, records)
    # Both, always: main() deletes DB_PATH before it starts.
    monkeypatch.setattr(backfill_db, "TELEMETRY_LOG", log)
    monkeypatch.setattr(backfill_db, "DB_PATH", str(db))
    backfill_db.main()
    return sqlite3.connect(db)


def test_backfill_stores_only_public_peers(tmp_path, monkeypatch):
    now = time.time_ns()
    private, public = "pk@172.17.0.2:1 (@ 0.5)", "pk@8.8.4.4:1 (@ 0.5)"
    anon = ws_server.anonymize_ip
    conn = run_backfill(tmp_path, monkeypatch, [
        make_record("get_terminal", now, "TXPRIVATE", peer="192.168.1.5",
                    target=private, outcome="success"),
        make_record("get_terminal", now + 1, "TXCGNAT", peer="100.64.0.1", outcome="success"),
        # The reporter is private but the far end is a real peer: shown there,
        # as the live server does.
        make_record("get_terminal", now + 2, "TXMIXED", peer="192.168.1.5",
                    target=public, outcome="success"),
        make_record("put_request", now + 3, "TXPUBLIC", peer="172.56.1.2"),
    ])
    expected = {("TXMIXED", anon("8.8.4.4")), ("TXPUBLIC", anon("172.56.1.2"))}
    assert set(conn.execute("SELECT tx_id, peer_id FROM events")) == expected
    assert set(conn.execute("SELECT tx_id, peer_id FROM tx_events")) == expected
    assert set(conn.execute("SELECT tx_id FROM transactions")) == {("TXMIXED",), ("TXPUBLIC",)}
    assert set(conn.execute("SELECT tx_id, peer_id FROM get_terminals")) == {
        ("TXMIXED", anon("8.8.4.4"))}
    conn.close()


def test_backfill_reads_dual_stack_address_fields(tmp_path, monkeypatch):
    now = time.time_ns()
    conn = run_backfill(tmp_path, monkeypatch, [
        peer_record(now, "put_request", "P", id="TXPUB", this_peer_addr="[::ffff:8.8.8.8]:1"),
        peer_record(now, "put_request", "Q", id="TXPRIV", this_peer_addr="[::ffff:192.168.1.5]:1"),
    ])
    rows = conn.execute("SELECT tx_id, peer_id FROM events").fetchall()
    conn.close()
    assert rows == [("TXPUB", ws_server.anonymize_ip("8.8.8.8"))]


def test_backfill_creates_every_index_the_server_expects(tmp_path, monkeypatch):
    conn = run_backfill(tmp_path, monkeypatch, [make_record("put_request", time.time_ns())])
    have = {name for (name,) in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND sql IS NOT NULL")}
    conn.close()
    assert have == {s.split("IF NOT EXISTS ")[1].split(" ON ")[0] for s in SCHEMA_INDEXES}


# ── extract_version_history ──

def lifecycle_record(ts, event_type, peer_id, **body):
    return {
        "timeUnixNano": str(ts),
        "attributes": [
            {"key": "event_type", "value": {"stringValue": event_type}},
            {"key": "peer_id", "value": {"stringValue": peer_id}},
        ],
        "body": {"stringValue": json.dumps(body)},
    }


def scan(path):
    lifecycle, peer_ips = {}, {}
    extract_version_history.process_file(str(path), lifecycle, peer_ips)
    return lifecycle, peer_ips


def test_a_corrupt_byte_does_not_end_the_file(tmp_path):
    log = tmp_path / "logs.jsonl"
    write_log(log, [lifecycle_record(5, "peer_startup", "P", version="1.0")])
    log.write_bytes(b'{"torn": "\xff\xfe\n' + log.read_bytes())
    lifecycle, _ = scan(log)
    assert set(lifecycle) == {"P"}


def test_script_runs_without_third_party_modules():
    """The script runs under the host's system Python, which lacks orjson."""
    import subprocess
    import sys
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    subprocess.run(
        [sys.executable, "-c",
         "import sys; sys.modules['orjson'] = None; import extract_version_history"],
        cwd=root, check=True)


def test_a_startup_dated_far_ahead_is_skipped(tmp_path):
    log = tmp_path / "logs.jsonl"
    year_ns = 365 * 24 * 3600 * 1_000_000_000
    write_log(log, [
        lifecycle_record(5, "peer_startup", "P", version="1.0"),
        lifecycle_record(time.time_ns() + year_ns, "peer_startup", "Q", version="1.0"),
    ])
    assert set(scan(log)[0]) == {"P"}


def test_a_later_public_ip_replaces_a_private_one(tmp_path):
    log = tmp_path / "logs.jsonl"
    write_log(log, [
        lifecycle_record(1, "x", "P", this_peer="P@192.168.1.5:1 (@ 0.5)"),
        lifecycle_record(2, "x", "P", requester="P@8.8.8.8:1 (@ 0.5)"),
        # A public address, once known, is kept.
        lifecycle_record(3, "x", "P", this_peer="P@10.0.0.1:1 (@ 0.5)"),
        lifecycle_record(4, "x", "P", this_peer="P@9.9.9.9:1 (@ 0.5)"),
    ])
    assert scan(log)[1] == {"P": "8.8.8.8"}


@pytest.mark.parametrize("first", [
    {"this_peer": "CI@172.17.0.2:1 (@ 0.5)"},
    # Bound to every interface, so its own string carries no IPv4 address.
    {"this_peer": "CI@[::]:1 (@ 0.5)", "target": "Gateway@8.8.8.8:1 (@ 0.5)"},
    {},
])
def test_a_test_peer_does_not_borrow_its_targets_public_ip(tmp_path, first):
    """`target` is often some other peer. Taking its address would turn CI
    nodes into production peers."""
    log = tmp_path / "logs.jsonl"
    write_log(log, [
        lifecycle_record(1, "x", "CI", **first),
        lifecycle_record(2, "x", "CI", target="Gateway@8.8.8.8:1 (@ 0.5)"),
    ])
    assert scan(log)[1] == {}


def test_a_peers_own_attribute_can_supply_its_public_ip(tmp_path):
    log = tmp_path / "logs.jsonl"
    write_log(log, [
        lifecycle_record(1, "x", "P@[::]:1 (@ 0.5)"),
        lifecycle_record(2, "x", "P@8.8.8.8:1 (@ 0.5)"),
    ])
    assert scan(log)[1] == {"P": "8.8.8.8"}


def test_backfill_does_not_store_an_event_under_the_other_end(tmp_path, monkeypatch):
    """from_peer_addr is the other end, not the peer the event belongs to."""
    monkeypatch.setattr(backfill_db, "HISTORY_EVENT_TYPES",
                        backfill_db.HISTORY_EVENT_TYPES | {"disconnect"})
    now = time.time_ns()
    conn = run_backfill(tmp_path, monkeypatch, [
        peer_record(now, "disconnect", "A@[::]:31337 (@ 0.1)", from_peer_addr="9.9.9.9:31337"),
        peer_record(now, "connect_rejected", "A@[::]:31337 (@ 0.1)", this_peer_addr="8.8.8.8:31337"),
    ])
    assert conn.execute("SELECT event_type, peer_id FROM events").fetchall() == [
        ("connect_rejected", ws_server.anonymize_ip("8.8.8.8"))]
