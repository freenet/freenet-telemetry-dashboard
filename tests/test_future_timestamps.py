"""Rows dated far in the future must not crowd out real history.

Telemetry from a sender with a wrong clock can carry dates years ahead. The
"most recent" queries sort by timestamp descending, so such rows would take
the slots meant for real history, and an age-based prune never removes them.
These tests pin the three layers of the handling: ingest drops such records,
the read paths ignore any already stored, and prune() deletes them.
"""
import asyncio
import sqlite3
import time

import orjson
import pytest

import backfill_db
import telemetry_db
from conftest import make_record
from telemetry_db import TelemetryDB

HOUR_NS = 60 * 60 * 1_000_000_000
YEAR_NS = 365 * 24 * HOUR_NS


def _count(db, table):
    return db.conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def _store_tx(db, tx_id, start_ns, peer="peer-a", contract=None):
    db.upsert_transaction(tx_id, "get", contract, None, start_ns, start_ns,
                          "settled", "success", 0.0, 1)
    db.insert_tx_event(tx_id, start_ns, "get_terminal", peer)


def _store_event(db, ts, event_type="get_terminal"):
    db.insert_event({"timestamp": ts, "event_type": event_type,
                     "peer_id": "peer-a"})


def _open(tmp_path):
    db = TelemetryDB(str(tmp_path / "t.db"))
    db.open()
    return db


class TestIngestDropsFutureRecords:
    def test_record_beyond_skew_is_dropped_everywhere(self, srv):
        future = time.time_ns() + 2 * HOUR_NS
        assert srv.process_record(make_record(
            "get_terminal", future, tx_id="fut", outcome="success")) is None
        srv.db.flush()
        assert "fut" not in srv.transactions
        assert not srv.event_history
        for table in ("events", "transactions", "tx_events", "get_terminals"):
            assert _count(srv.db, table) == 0, table
        assert srv._future_skew_drops == 1

    def test_record_within_skew_is_kept(self, srv):
        """Ordinary clock skew (well under the limit) is still accepted."""
        slightly_ahead = time.time_ns() + 30 * 60 * 1_000_000_000
        assert srv.process_record(make_record(
            "get_terminal", slightly_ahead, tx_id="ok", outcome="success")) is not None
        srv.db.flush()
        assert "ok" in srv.transactions
        assert _count(srv.db, "events") == 1
        assert _count(srv.db, "transactions") == 1


class TestReadsIgnoreStoredFutureRows:
    """Rows written before the ingest guard existed are still in the live DB."""

    def test_recent_transactions_are_not_crowded_out(self, tmp_path):
        db = _open(tmp_path)
        try:
            now = time.time_ns()
            for i in range(5):
                _store_tx(db, f"future-{i}", now + (i + 1) * YEAR_NS)
            _store_tx(db, "real", now - 1_000_000_000)
            db.flush()
            got = db.get_recent_transactions(limit=1)
            assert [t["tx_id"] for t in got] == ["real"]
            got = db.get_recent_transactions(limit=1, ops={"get"})
            assert [t["tx_id"] for t in got] == ["real"]
        finally:
            db.close()

    def test_recent_events_and_time_range_ignore_future_rows(self, tmp_path):
        db = _open(tmp_path)
        try:
            now = time.time_ns()
            real = now - 1_000_000_000
            _store_event(db, now + 100 * YEAR_NS)
            _store_event(db, real)
            db.flush()
            assert [e["timestamp"] for e in db.get_recent_events(limit=1)] == [real]
            assert db.get_time_range() == (real, real)
        finally:
            db.close()

    def test_active_contracts_window_is_anchored_to_real_rows(self, tmp_path):
        """The default 7-day window is measured back from the newest event,
        so one event dated years ahead would leave it empty."""
        db = _open(tmp_path)
        try:
            now = time.time_ns()
            real = now - 1_000_000_000
            _store_event(db, now + 100 * YEAR_NS)
            _store_event(db, real)
            _store_tx(db, "tx", real, contract="CK")
            db.flush()
            assert "CK" in db.get_active_contracts()
        finally:
            db.close()


class TestPruneDeletesFutureRows:
    def test_prune_removes_future_rows_and_keeps_current_ones(self, tmp_path):
        db = _open(tmp_path)
        try:
            now = time.time_ns()
            future = now + 100 * YEAR_NS
            real = now - 1_000_000_000
            for ts, tx in ((future, "future"), (real, "real")):
                _store_event(db, ts)
                _store_tx(db, tx, ts)
                db.insert_get_terminal(ts, tx, "peer-a", None, "success",
                                       False, 1, 1, 1.0)
                db._flow_buf.append((ts, "a", "b", "get_terminal", tx))
            db.flush()

            db.prune()

            for table in ("events", "flows", "get_terminals"):
                rows = db.conn.execute(f"SELECT timestamp_ns FROM {table}").fetchall()
                assert rows == [(real,)], table
            assert db.conn.execute(
                "SELECT tx_id FROM transactions").fetchall() == [("real",)]
            assert db.conn.execute(
                "SELECT tx_id FROM tx_events").fetchall() == [("real",)]
        finally:
            db.close()

    def test_prune_probes_use_the_timestamp_indexes(self, tmp_path):
        """The live tables hold tens of millions of rows; the widened WHERE
        clause must still seek through the timestamp index, not scan."""
        db = _open(tmp_path)
        try:
            for stmt in telemetry_db.SCHEMA_INDEXES:
                db.conn.execute(stmt)
            probes = {
                "events": (telemetry_db.PRUNE_ROW_SQL.format(table="events"), "idx_events_ts"),
                "flows": (telemetry_db.PRUNE_ROW_SQL.format(table="flows"), "idx_flows_ts"),
                "transactions": (telemetry_db.PRUNE_TX_SQL, "idx_tx_start"),
            }
            for table, (sql, index) in probes.items():
                plan = " | ".join(str(row[-1]) for row in db.conn.execute(
                    "EXPLAIN QUERY PLAN " + sql, (0, 1, 10)))
                assert index in plan, (table, plan)
                assert f"SCAN {table}" not in plan, (table, plan)
        finally:
            db.close()


def test_backfill_skips_future_records(tmp_path, monkeypatch):
    now = time.time_ns()
    records = [
        make_record("get_terminal", now - 1_000_000_000, tx_id="real", outcome="success"),
        make_record("get_terminal", now + 100 * YEAR_NS, tx_id="future", outcome="success"),
    ]
    log = tmp_path / "logs.jsonl"
    log.write_bytes(orjson.dumps(
        {"resourceLogs": [{"scopeLogs": [{"logRecords": records}]}]}) + b"\n")
    db_path = tmp_path / "backfill.db"
    monkeypatch.setattr(backfill_db, "TELEMETRY_LOG", log)
    monkeypatch.setattr(backfill_db, "DB_PATH", str(db_path))

    backfill_db.main()

    conn = sqlite3.connect(str(db_path))
    try:
        assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1
        assert conn.execute(
            "SELECT tx_id FROM transactions").fetchall() == [("real",)]
    finally:
        conn.close()


class TestReviewFollowUps:
    def test_future_record_with_numeric_peer_id_is_dropped(self, srv):
        rec = make_record("get_terminal", time.time_ns() + 2 * HOUR_NS,
                          tx_id="n", outcome="success")
        rec["attributes"] = [a for a in rec["attributes"] if a["key"] != "peer_id"]
        rec["attributes"].append({"key": "peer_id", "value": {"doubleValue": 1.5}})
        assert srv.process_record(rec) is None
        assert srv._future_skew_drops == 1

    def test_current_record_with_numeric_peer_id_does_not_raise(self, srv):
        rec = make_record("get_terminal", time.time_ns(), tx_id="n", outcome="success")
        rec["attributes"] = [a for a in rec["attributes"] if a["key"] != "peer_id"]
        rec["attributes"].append({"key": "peer_id", "value": {"doubleValue": 1.5}})
        srv.process_record(rec)

    def test_float_timestamp_is_guarded_too(self, srv):
        rec = make_record("get_terminal", 0, tx_id="f", outcome="success")
        rec["timeUnixNano"] = float(time.time_ns() + 2 * HOUR_NS)
        assert srv.process_record(rec) is None
        assert "f" not in srv.transactions

    @pytest.mark.parametrize("event_type,table", [
        ("netcheck_run", "check_runs"), ("netcheck_op", "check_ops")])
    @pytest.mark.parametrize("as_sent", [
        lambda ts: ts, str, lambda ts: f"+{ts}", lambda ts: f" {ts}"],
        ids=["int", "str", "plus", "space"])
    def test_netcheck_body_timestamp_is_guarded(self, srv, event_type, table, as_sent):
        now = time.time_ns()
        assert srv.process_record(make_record(
            event_type, now, run_id="r-future", scenario="s",
            timestamp=as_sent(now + YEAR_NS))) is None
        srv.db.flush()
        assert _count(srv.db, table) == 0
        assert srv._future_skew_drops == 1

    @pytest.mark.parametrize("event_type,table", [
        ("netcheck_run", "check_runs"), ("netcheck_op", "check_ops")])
    def test_netcheck_with_current_text_timestamp_is_stored(self, srv, event_type, table):
        """Control for the test above: the same record, dated now, is stored."""
        now = time.time_ns()
        event = srv.process_record(make_record(
            event_type, now, run_id="r", scenario="s",
            timestamp=str(now - 1_000_000_000)))
        assert event is not None
        assert event["timestamp"] == now - 1_000_000_000  # normalised to int
        srv.db.flush()
        assert _count(srv.db, table) == 1

    def test_malformed_netcheck_body_timestamp_does_not_raise(self, srv):
        """A bad value reaches the insert, which logs and skips it, rather
        than raising out of process_record and losing the rest of the line."""
        now = time.time_ns()
        for bad in ("\u00b2", "9" * 5000, "-" + "9" * 30):
            event = srv.process_record(make_record(
                "netcheck_run", now, run_id="r", scenario="s", timestamp=bad))
            if event is not None:
                srv.json_encode(event)  # the live broadcast must still encode
        srv.db.flush()
        assert _count(srv.db, "check_runs") == 0

    def test_check_state_ignores_stored_future_runs(self, tmp_path):
        db = _open(tmp_path)
        try:
            now = time.time_ns()
            db.insert_check_run({"run_id": "future", "scenario": "s-future",
                                 "timestamp": now + YEAR_NS})
            db.insert_check_run({"run_id": "real", "scenario": "s",
                                 "timestamp": now - 1_000_000_000})
            db.flush()
            state = db.get_check_state(run_limit=1)
            assert [r["run_id"] for r in state["runs"]] == ["real"]
            assert state["scenarios"] == ["s"]
        finally:
            db.close()

    def test_sampled_events_on_a_small_table_ignore_future_rows(self, tmp_path):
        db = _open(tmp_path)
        try:
            now = time.time_ns()
            real = [now - 2_000_000_000, now - 1_000_000_000]
            _store_event(db, now + 100 * YEAR_NS)
            for ts in real:
                _store_event(db, ts)
            db.flush()
            got = [e["timestamp"] for e in db.get_sampled_events(limit=100)]
            assert got == real
        finally:
            db.close()

    def test_time_range_of_only_future_rows_is_empty(self, tmp_path):
        db = _open(tmp_path)
        try:
            _store_event(db, time.time_ns() + 100 * YEAR_NS)
            db.flush()
            assert db.get_time_range() == (0, 0)
        finally:
            db.close()

    def test_startup_propagation_ignores_future_rows(self, srv):
        now = time.time_ns()
        future = now + 10 * YEAR_NS
        for i, peer in enumerate(("p1", "p2", "p3")):
            srv.db.insert_event({"timestamp": future + i, "event_type": "update_success",
                                 "peer_id": peer, "contract_full": "CK",
                                 "state_hash_after": "h1"})
        srv.db.flush()
        srv.precompute_propagation_from_db()
        assert "CK" not in srv.contract_propagation

    def test_restored_snapshot_drops_future_entries(self, srv):
        now = time.time_ns()
        future, real = now + YEAR_NS, now - 1_000_000_000
        srv.contract_states.update({
            "CK": {"fut": {"timestamp": future, "hash": "x"},
                   "ok": {"timestamp": real, "hash": "y"}},
            "CK2": {"fut": {"timestamp": future, "hash": "x"}},
        })
        srv.contract_propagation.update({
            "A": {"first_seen": future, "last_seen": future, "peers": {}},
            "B": {"first_seen": real, "last_seen": real, "peers": {},
                  "previous": {"first_seen": future, "last_seen": future}},
        })
        srv.drop_future_dated_snapshot_entries()
        assert srv.contract_states == {"CK": {"ok": {"timestamp": real, "hash": "y"}}}
        assert list(srv.contract_propagation) == ["B"]
        assert srv.contract_propagation["B"]["previous"] is None

    def test_startup_drops_future_snapshot_entries(self, srv, monkeypatch):
        class NoLog:  # stops load_initial_state before it reads any log
            def open(self):
                return False

            def close(self):
                pass

        monkeypatch.setattr(srv, "log_tail", None)
        monkeypatch.setattr(srv, "open_log_tail", NoLog)
        future = time.time_ns() + YEAR_NS
        srv.db.set_meta("contract_states", orjson.dumps(
            {"CK": {"fut": {"timestamp": future, "hash": "x"}}}).decode())
        srv.db.set_meta("contract_propagation", orjson.dumps(
            {"A": {"first_seen": future, "last_seen": future, "peers": {}}}).decode())
        asyncio.run(srv.load_initial_state())
        assert srv.contract_states == {}
        assert srv.contract_propagation == {}

    def test_prune_keeps_rows_slightly_ahead(self, tmp_path):
        """If this host's clock runs a few hours slow, current rows look
        "future". Reads hide them, but prune() must not delete them."""
        db = _open(tmp_path)
        try:
            now = time.time_ns()
            _store_event(db, now + 3 * HOUR_NS)
            _store_event(db, now + 30 * HOUR_NS)  # past the 24h margin
            db.flush()
            db.prune()
            assert db.conn.execute("SELECT timestamp_ns FROM events").fetchall() == [
                (now + 3 * HOUR_NS,)]
        finally:
            db.close()


def test_long_backfill_keeps_records_written_after_it_started(tmp_path, monkeypatch):
    """The backfill reads to the log's moving end, so the future limit must
    follow the clock rather than be fixed when the run starts."""
    now = time.time_ns()
    calls = []

    def fake_limit(now_ns=None):
        calls.append(1)
        return now - 1 if len(calls) == 1 else now + HOUR_NS

    log = tmp_path / "logs.jsonl"
    with open(log, "wb") as f:
        for ts, tx in ((now - 1_000_000_000, "early"), (now, "late")):
            rec = make_record("get_terminal", ts, tx_id=tx, outcome="success")
            f.write(orjson.dumps({"resourceLogs": [{"scopeLogs": [
                {"logRecords": [rec]}]}]}) + b"\n")
    db_path = tmp_path / "backfill.db"
    monkeypatch.setattr(backfill_db, "TELEMETRY_LOG", log)
    monkeypatch.setattr(backfill_db, "DB_PATH", str(db_path))
    monkeypatch.setattr(backfill_db, "future_limit_ns", fake_limit)

    backfill_db.main()

    conn = sqlite3.connect(str(db_path))
    try:
        assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 2
    finally:
        conn.close()
