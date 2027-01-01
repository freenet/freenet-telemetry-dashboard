"""Rows dated far in the future must not crowd out real history.

Telemetry from a sender with a wrong clock can carry dates years ahead. The
"most recent" queries sort by timestamp descending, so such rows would take
the slots meant for real history, and an age-based prune never removes them.
These tests pin the three layers of the handling: ingest drops such records,
the read paths ignore any already stored, and prune() deletes them.
"""
import sqlite3
import time

import orjson

import backfill_db
import telemetry_db
from conftest import make_record
from telemetry_db import MAX_FUTURE_SKEW_NS, TelemetryDB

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
        slightly_ahead = time.time_ns() + MAX_FUTURE_SKEW_NS // 2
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
        """The default 7-day window was measured back from the newest event,
        so one event dated years ahead emptied the rebuilt contract state."""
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
