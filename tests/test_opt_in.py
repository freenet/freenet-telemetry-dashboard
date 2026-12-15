"""Opt-in sharing: join counts by version and the date counts started to fall."""
import orjson
import pytest

import opt_in
from telemetry_db import TelemetryDB
import ws_server

NOW = opt_in.FLIP_NOT_BEFORE_NS + 10 * 24 * opt_in.HOUR_NS
GW = "abc@5.9.111.215:31337 (@ 0.9)"


@pytest.fixture
def db(tmp_path):
    d = TelemetryDB(str(tmp_path / "t.db"))
    d.open()
    yield d
    d.close()


@pytest.fixture(autouse=True)
def gateways(monkeypatch):
    monkeypatch.setattr(opt_in, "gateway_addresses",
                        lambda: frozenset({"5.9.111.215:31337", "5.9.111.215:31338"}))


def body(**transports):
    return {"gateway_joins": transports}


def test_joins_sum_transports_and_keep_small_cells_hidden(db):
    j = opt_in.GatewayJoins()
    j.observe(db, GW, body(legacy_intro={"0.2.177": 5, "0.2.159": "<5"},
                           native={"0.2.177": 1200, "0.2.176": "<5"}), NOW, NOW)
    j.observe(db, GW.replace("31337", "31338"), body(native={"0.2.176": "<5"}), NOW, NOW)
    assert j.summary(NOW)["rows"] == [
        {"version": "0.2.177", "joins": "1,205"},
        {"version": "0.2.176", "joins": "2 to 8"},
        {"version": "0.2.159", "joins": "<5"},
    ]


def test_joins_reject_strangers_duplicates_stale_and_junk(db):
    j = opt_in.GatewayJoins()
    good = body(native={"0.2.177": 7})
    j.observe(db, "x@1.2.3.4:31337 (@ 0.1)", good, NOW, NOW)
    j.observe(db, GW, good, NOW - 8 * 24 * opt_in.HOUR_NS, NOW)
    j.observe(db, GW, good, NOW + 5 * opt_in.HOUR_NS, NOW)
    j.observe(db, GW, {"gateway_joins": "nope"}, NOW, NOW)
    j.observe(db, GW, body(native={"<b>": 3, "0.2.1": -1, "0.2.2": True,
                                   "0.2.3": 10**9}), NOW, NOW)
    assert j.summary(NOW)["rows"] == []
    j.observe(db, GW, good, NOW, NOW)
    j.observe(db, GW, body(native={"0.2.177": 900}), NOW + 1, NOW)
    assert j.summary(NOW)["rows"] == [{"version": "0.2.177", "joins": "7"}]


def test_joins_survive_restart_and_expire(db):
    j = opt_in.GatewayJoins()
    j.observe(db, GW, body(native={"0.2.177": 7}), NOW, NOW)
    again = opt_in.GatewayJoins()
    again.load(db)
    assert again.summary(NOW)["rows"] == [{"version": "0.2.177", "joins": "7"}]
    assert again.summary(NOW + 9 * 24 * opt_in.HOUR_NS)["rows"] == []


def test_flip_date_needs_several_nodes_and_persists(db, monkeypatch):
    monkeypatch.setattr(opt_in.time, "time_ns", lambda: NOW)
    f = opt_in.FlipDate()
    for peer in "abc":
        f.observe(db, "0.2.177", peer, NOW)
        f.observe(db, "0.2.178", peer, opt_in.FLIP_NOT_BEFORE_NS - 1)
    f.observe(db, "0.2.178", "a", NOW - 5)
    f.observe(db, "0.2.178", "a", NOW - 4)
    f.observe(db, "0.2.179", "b", NOW)
    assert f.ns is None
    f.observe(db, "0.2.178", "c", NOW)
    assert f.ns == NOW - 5
    again = opt_in.FlipDate()
    again.load(db)
    assert again.ns == NOW - 5


def test_records_reach_state_through_process_record(db, monkeypatch):
    monkeypatch.setattr(ws_server, "db", db)
    monkeypatch.setattr(ws_server, "gateway_joins", opt_in.GatewayJoins())
    record = {
        "timeUnixNano": str(opt_in.time.time_ns()),
        "attributes": [
            {"key": "event_type", "value": {"stringValue": "join_versions"}},
            {"key": "peer_id", "value": {"stringValue": GW}},
        ],
        "body": {"stringValue": orjson.dumps(body(native={"0.2.177": 9})).decode()},
    }
    assert ws_server.process_record(record) is None
    assert ws_server.gateway_joins.summary()["rows"] == [{"version": "0.2.177", "joins": "9"}]
