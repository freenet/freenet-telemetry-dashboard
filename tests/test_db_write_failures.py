"""A failed flush must not stop persistence or lose the resume position.

One lock held longer than busy_timeout used to switch DB writes off until the
next restart, while the cleanup loop kept moving `ingest_offset` forward, so
the restart then skipped everything that had not been stored.
"""
import asyncio
import sqlite3
import time

import orjson
import pytest

import telemetry_db
from conftest import make_record
from telemetry_db import TelemetryDB


@pytest.fixture
def db(tmp_path):
    d = TelemetryDB(str(tmp_path / "t.db"))
    d.open()
    d.conn.execute("PRAGMA busy_timeout=0")
    yield d
    d.close()


class Lock:
    """Another process holding the SQLite write lock."""

    def __init__(self, path):
        self.conn = sqlite3.connect(path, isolation_level=None)
        self.conn.execute("BEGIN IMMEDIATE")

    def release(self):
        self.conn.execute("ROLLBACK")
        self.conn.close()


def add_event(db, n, **extra):
    db.insert_event({"timestamp": n, "event_type": "put_request",
                     "peer_id": f"p{n}", **extra})


def stored(db, table="events"):
    return [r[0] for r in db.conn.execute(
        f"SELECT timestamp_ns FROM {table} ORDER BY timestamp_ns")]


def retry_now(db):
    db._retry_at = 0.0
    db._try_flush()


def test_rows_survive_a_lock_and_are_written_once_it_clears(db):
    lock = Lock(db.db_path)
    add_event(db, 1)
    db.insert_tx_event("tx", 1, "put_request", "p1")
    db._try_flush()
    add_event(db, 2)  # still accepted while the database is locked
    assert db._enabled is True
    assert db.durable is False
    assert db.write_health()["db_write_ok"] is False

    lock.release()
    retry_now(db)
    assert stored(db) == [1, 2]
    assert stored(db, "tx_events") == [1]
    assert db.durable is True
    assert db.write_health() == {
        "db_write_ok": True, "rows_buffered": 0, "rows_dropped": 0}


def test_ingest_itself_retries_after_the_backoff(db):
    """No outside call is needed: the next insert after the delay flushes."""
    db._FLUSH_SIZE = 2
    lock = Lock(db.db_path)
    add_event(db, 1)
    add_event(db, 2)
    lock.release()
    add_event(db, 3)
    assert stored(db) == [], "must wait out the backoff"
    db._retry_at = time.monotonic() - 0.001
    add_event(db, 4)
    assert stored(db) == [1, 2, 3, 4]


def test_backoff_doubles_to_a_bound_and_resets(db):
    lock = Lock(db.db_path)
    add_event(db, 1)
    delays = []
    for _ in range(9):
        before = time.monotonic()
        retry_now(db)
        delays.append(round(db._retry_at - before))
    assert delays == [1, 2, 4, 8, 16, 32, 60, 60, 60]
    lock.release()
    retry_now(db)
    assert db.write_health()["db_write_ok"] is True

    lock = Lock(db.db_path)
    add_event(db, 2)
    before = time.monotonic()
    db._try_flush()
    assert round(db._retry_at - before) == 1
    lock.release()


def test_other_sqlite_errors_are_retried_too(db):
    db.conn.execute("ALTER TABLE events RENAME TO events_gone")
    add_event(db, 1)
    db._try_flush()
    assert db._enabled is True
    db.conn.execute("ALTER TABLE events_gone RENAME TO events")
    retry_now(db)
    assert stored(db) == [1]


def test_a_transaction_left_open_does_not_block_every_retry(db):
    db.conn.execute("BEGIN")
    add_event(db, 1)
    db.flush()
    assert stored(db) == [1]
    assert db.conn.in_transaction is False


def test_buffers_are_bounded_and_the_oldest_rows_go_first(db, monkeypatch):
    monkeypatch.setattr(telemetry_db, "MAX_BUFFERED_ROWS", 5)
    db._FLUSH_SIZE = 1
    lock = Lock(db.db_path)
    for n in range(1, 9):
        db.insert_tx_event("tx", n, "put_request", "p")
        db.upsert_transaction(f"tx{n}", "put", None, None, n, n, "open", None, 0, 1)
        add_event(db, n)
    assert db.write_health() == {
        "db_write_ok": False, "rows_buffered": 15, "rows_dropped": 9}
    lock.release()
    retry_now(db)
    assert stored(db) == [4, 5, 6, 7, 8]
    assert stored(db, "tx_events") == [4, 5, 6, 7, 8]
    assert [r[0] for r in db.conn.execute(
        "SELECT tx_id FROM transactions ORDER BY tx_id")] == [
            "tx4", "tx5", "tx6", "tx7", "tx8"]


@pytest.mark.parametrize("bad", [
    {"tx_id": 1 << 63},           # OverflowError
    {"tx_id": {"not": "text"}},   # unsupported type
    {"event_type": None},         # NOT NULL constraint
])
def test_a_row_sqlite_refuses_is_skipped_not_retried_forever(db, bad):
    add_event(db, 1)
    add_event(db, 2, **bad)
    add_event(db, 3)
    db.flush()
    assert stored(db) == [1, 3]
    assert db.durable is True
    assert db.write_health()["rows_dropped"] == 1


def test_check_results_survive_a_lock(db):
    lock = Lock(db.db_path)
    db.insert_check_run({"run_id": "r", "scenario": "put_get", "timestamp": 1})
    db.insert_check_op({"run_id": "r", "scenario": "put_get", "timestamp": 1,
                        "op": "put", "ok": True})
    assert db.durable is False
    lock.release()
    db.flush()
    assert stored(db, "check_runs") == [1]
    assert stored(db, "check_ops") == [1]


# ---- ws_server: ingest_offset ----


def run_one_cleanup(srv, monkeypatch):
    """Run the body of periodic_cleanup() exactly once."""
    naps = 0

    async def one_nap(_seconds):
        nonlocal naps
        naps += 1
        if naps > 1:
            raise asyncio.CancelledError

    monkeypatch.setattr(srv.asyncio, "sleep", one_nap)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(srv.periodic_cleanup())
    monkeypatch.undo()


def test_cleanup_keeps_the_offset_until_rows_are_stored(srv, tmp_path, monkeypatch):
    log = tmp_path / "logs.jsonl"
    log.write_text("x" * 100)
    srv.db.conn.execute("PRAGMA busy_timeout=0")
    srv.db.set_meta("ingest_offset", "7")
    now = time.time_ns()

    lock = Lock(srv.db.db_path)
    add_event(srv.db, now)
    srv.db._try_flush()  # as ingest does
    monkeypatch.setattr(srv, "TELEMETRY_LOG", log)
    run_one_cleanup(srv, monkeypatch)
    lock.release()
    # The lock is gone, so only the unwritten row can hold the offset back.
    monkeypatch.setattr(srv, "TELEMETRY_LOG", log)
    monkeypatch.setattr(srv.db, "flush", lambda: None)
    run_one_cleanup(srv, monkeypatch)
    assert srv.db.get_meta("ingest_offset") == "7"

    monkeypatch.setattr(srv, "TELEMETRY_LOG", log)
    run_one_cleanup(srv, monkeypatch)
    assert stored(srv.db) == [now]
    assert srv.db.get_meta("ingest_offset") == "100"


def write_log(path, count):
    now = time.time_ns()
    lines = []
    for n in range(count):
        rec = make_record("put_request", now + n, tx_id=f"tx{n}", contract_key="ck")
        lines.append(orjson.dumps(
            {"resourceLogs": [{"scopeLogs": [{"logRecords": [rec]}]}]}).decode())
    path.write_text("\n".join(lines) + "\n")


def test_startup_replay_survives_a_lock_and_keeps_the_offset(srv, tmp_path, monkeypatch):
    log = tmp_path / "logs.jsonl"
    write_log(log, 3)
    monkeypatch.setattr(srv, "TELEMETRY_LOG", log)
    srv.db.conn.execute("PRAGMA busy_timeout=0")
    lock = Lock(srv.db.db_path)
    asyncio.run(srv.load_initial_state())
    lock.release()
    assert srv.db.get_meta("ingest_offset") is None
    srv.db.flush()
    assert len(stored(srv.db)) == 3


def test_startup_replay_waits_instead_of_dropping_rows(srv, tmp_path, monkeypatch):
    """Replay reads far faster than live ingest, so it could overflow the
    buffers within one backoff delay."""
    log = tmp_path / "logs.jsonl"
    write_log(log, 30)
    monkeypatch.setattr(srv, "TELEMETRY_LOG", log)
    monkeypatch.setattr(telemetry_db, "MAX_BUFFERED_ROWS", 10)
    srv.db._FLUSH_SIZE = 2
    srv.db.conn.execute("PRAGMA busy_timeout=0")
    lock = Lock(srv.db.db_path)
    naps = []

    async def nap(seconds):
        naps.append(seconds)
        if len(naps) == 3:
            lock.release()
        srv.db._retry_at = 0.0

    monkeypatch.setattr(srv.asyncio, "sleep", nap)
    asyncio.run(srv.load_initial_state())
    assert len(naps) == 3
    assert len(stored(srv.db)) == 30
    assert srv.db.write_health()["rows_dropped"] == 0
    assert srv.db.get_meta("ingest_offset") == str(log.stat().st_size)


def test_startup_does_not_wait_forever_for_a_broken_database(srv, tmp_path, monkeypatch):
    log = tmp_path / "logs.jsonl"
    write_log(log, 30)
    monkeypatch.setattr(srv, "TELEMETRY_LOG", log)
    monkeypatch.setattr(telemetry_db, "MAX_BUFFERED_ROWS", 10)
    monkeypatch.setattr(srv, "REPLAY_DB_WAIT_SECONDS", 0.05)
    srv.db._FLUSH_SIZE = 2
    srv.db.conn.execute("PRAGMA busy_timeout=0")
    lock = Lock(srv.db.db_path)
    asyncio.run(srv.load_initial_state())
    lock.release()
    assert srv.db.get_meta("ingest_offset") is None


def test_state_message_reports_write_health(srv):
    assert srv.get_network_state()["db_health"] == {
        "db_write_ok": True, "rows_buffered": 0, "rows_dropped": 0}
