"""A failed flush must not stop persistence or lose the resume position.

One lock held longer than busy_timeout used to switch DB writes off until the
next restart, while the cleanup loop kept moving `ingest_offset` forward, so
the restart then skipped everything that had not been stored.
"""
import asyncio
import contextlib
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


class Clock:
    """The time module with a monotonic() that moves only when told to."""

    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now

    def __getattr__(self, name):
        return getattr(time, name)


@pytest.fixture
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(telemetry_db, "time", c)
    return c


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


def test_ingest_itself_retries_after_the_backoff(db, clock):
    """No outside call is needed: the next insert after the delay flushes."""
    db._FLUSH_SIZE = 2
    lock = Lock(db.db_path)
    add_event(db, 1)
    add_event(db, 2)
    lock.release()
    clock.now += 0.9
    add_event(db, 3)
    assert stored(db) == [], "must wait out the backoff"
    clock.now += 0.1
    add_event(db, 4)
    assert stored(db) == [1, 2, 3, 4]


def test_backoff_doubles_to_a_bound_and_resets(db, clock):
    lock = Lock(db.db_path)
    add_event(db, 1)
    delays = []
    for _ in range(9):
        retry_now(db)
        delays.append(db._retry_at - clock.now)
    assert delays == [1, 2, 4, 8, 16, 32, 60, 60, 60]
    lock.release()
    retry_now(db)
    assert db.write_health()["db_write_ok"] is True

    lock = Lock(db.db_path)
    add_event(db, 2)
    db._try_flush()
    assert db._retry_at - clock.now == 1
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

    db.conn.execute("BEGIN")
    db.prune()  # drops the row above, which is decades old
    assert stored(db) == []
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


def add_check_run(db, verdict):
    db.insert_check_run({"run_id": "r", "scenario": "put_get", "timestamp": 1,
                         "verdict": verdict})


def test_check_results_survive_a_lock_in_order(db, clock):
    lock = Lock(db.db_path)
    add_check_run(db, "fail")
    assert db.durable is False
    assert db.write_health()["db_write_ok"] is False
    retry_at = db._retry_at
    db.insert_check_op({"run_id": "r", "scenario": "put_get", "timestamp": 1,
                        "op": "put", "ok": True})
    assert db._flush_failures == 1 and db._retry_at == retry_at, \
        "a second row must not block on the lock again"
    lock.release()
    add_check_run(db, "pass")  # newer: must not be overwritten by the first
    db.flush()
    assert db.conn.execute("SELECT verdict FROM check_runs").fetchall() == [("pass",)]
    assert stored(db, "check_ops") == [1]


def test_check_results_are_written_at_once(db):
    add_check_run(db, "pass")
    assert stored(db, "check_runs") == [1]


def test_get_outcomes_survive_a_lock(db):
    now = time.time_ns()
    lock = Lock(db.db_path)
    for ts, outcome in ((now - 2, "success"), (now - 1, "not_found")):
        db.insert_get_terminal(ts, "tx", "p", "ck", outcome, False, 1, 1, 1.0)
    db._try_flush()
    assert db.durable is False
    lock.release()
    retry_now(db)
    assert stored(db, "get_terminals") == [now - 2, now - 1]
    assert db.conn.execute(
        "SELECT last_ok_ns, last_nf_after_ok_ns FROM contract_reachability"
    ).fetchall() == [(now - 2, now - 1)]


def test_gateway_joins_survive_a_lock(db, monkeypatch):
    import opt_in
    monkeypatch.setattr(opt_in, "gateway_addresses", lambda: {"1.2.3.4:31337"})
    joins = opt_in.GatewayJoins()
    lock = Lock(db.db_path)
    joins.observe(db, "x@1.2.3.4:31337 (@ 0.1)", {"gateway_joins": {
        opt_in.TRANSPORTS[0]: {"0.2.177": 7}}}, time.time_ns())
    assert joins.hours
    assert db.durable is False
    lock.release()
    db.flush()
    reloaded = opt_in.GatewayJoins()
    reloaded.load(db)
    assert reloaded.hours == joins.hours


# ---- ws_server: ingest_offset ----


@pytest.fixture
def live(srv, tmp_path, monkeypatch, clock):
    """srv with a log file, a stopped clock, no lock wait and no DNS."""
    monkeypatch.setattr(srv, "time", clock)
    monkeypatch.setattr(srv, "TELEMETRY_LOG", tmp_path / "logs.jsonl")
    monkeypatch.setattr(srv, "resolve_gateways", lambda: None)
    srv.db.conn.execute("PRAGMA busy_timeout=0")
    return srv


def run_one_cleanup(srv):
    """Run the body of periodic_cleanup() exactly once."""
    naps = 0

    async def one_nap(_seconds):
        nonlocal naps
        naps += 1
        if naps > 1:
            raise asyncio.CancelledError

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(srv.asyncio, "sleep", one_nap)
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(srv.periodic_cleanup())


def test_cleanup_keeps_the_offset_until_rows_are_stored(live, monkeypatch):
    live.TELEMETRY_LOG.write_text("x" * 99 + "\n")
    live.log_tail = live.open_log_tail()
    live.log_tail.readline()
    live.db.set_meta("ingest_offset", "7")
    now = time.time_ns()

    lock = Lock(live.db.db_path)
    add_event(live.db, now)
    live.db._try_flush()  # as ingest does
    run_one_cleanup(live)
    lock.release()
    assert live.db.get_meta("ingest_offset") == "7"
    # The lock is gone, so only the unwritten row can hold the offset back.
    with monkeypatch.context() as mp:
        mp.setattr(live.db, "flush", lambda: None)
        run_one_cleanup(live)
    assert live.db.get_meta("ingest_offset") == "7"

    run_one_cleanup(live)
    assert stored(live.db) == [now]
    assert live.db.get_meta("ingest_offset") == "100"


def test_cleanup_meets_a_lock_only_once_per_round(live, monkeypatch):
    """Each write attempt can block the event loop for the whole busy_timeout."""
    add_event(live.db, time.time_ns())
    calls = []
    lock = Lock(live.db.db_path)
    with monkeypatch.context() as mp:
        mp.setattr(live.db, "set_meta", lambda key, value: calls.append(key))
        run_one_cleanup(live)
        assert calls == []
        lock.release()
        run_one_cleanup(live)
    assert {"peer_lifecycle", "hosting_evictions"} <= set(calls)


@pytest.fixture
def prunes(live, monkeypatch):
    """One entry per prune() call."""
    calls = []
    monkeypatch.setattr(live.db, "prune", lambda: calls.append(True))
    return calls


@pytest.mark.parametrize("rows_waiting", [True, False])
def test_cleanup_does_not_prune_while_the_db_is_locked(live, prunes, rows_waiting):
    """prune() would block for the busy_timeout a second time. Without rows to
    flush, only the snapshots meet the lock, and db_write_ok stays true."""
    if rows_waiting:
        add_event(live.db, time.time_ns())
    lock = Lock(live.db.db_path)
    run_one_cleanup(live)
    assert live.db.write_health()["db_write_ok"] is not rows_waiting
    assert prunes == []
    lock.release()
    run_one_cleanup(live)
    assert prunes == [True]


def test_cleanup_prunes_when_the_snapshots_fail_for_another_reason(live, prunes):
    """Such a failure can last, and the database would grow without limit."""
    live.db.conn.execute("ALTER TABLE meta RENAME TO meta_gone")
    run_one_cleanup(live)
    assert prunes == [True]


@pytest.mark.parametrize("code, locked", [
    (sqlite3.SQLITE_BUSY, True),
    (sqlite3.SQLITE_BUSY_SNAPSHOT, True),
    (sqlite3.SQLITE_FULL, False),
    (None, False),
])
def test_only_busy_codes_are_lock_errors(code, locked):
    e = sqlite3.OperationalError("x")
    if code is not None:
        e.sqlite_errorcode = code
    assert telemetry_db.is_lock_error(e) is locked


def test_flows_do_not_depend_on_what_has_been_flushed(srv):
    """Flows come from the transaction in memory, so a large backlog costs
    nothing and events already in the database are still counted."""
    now = time.time_ns()
    srv.process_record(make_record(
        "put_request", now, tx_id="t", peer="8.8.8.8", contract_key="ck"))
    srv.db.flush()
    srv.process_record(make_record(
        "put_success", now + 10, tx_id="t", peer="9.9.9.9", contract_key="ck"))
    srv.db.flush()
    rows = srv.db.conn.execute(
        "SELECT timestamp_ns, event_type, tx_id FROM flows").fetchall()
    assert rows == [(now + 5, "put_success", "t")]


def write_log(path, count):
    now = time.time_ns()
    lines = []
    for n in range(count):
        rec = make_record("put_request", now + n, tx_id=f"tx{n}", contract_key="ck")
        lines.append(orjson.dumps(
            {"resourceLogs": [{"scopeLogs": [{"logRecords": [rec]}]}]}).decode())
    path.write_text("\n".join(lines) + "\n")


def test_startup_replay_survives_a_lock_and_keeps_the_offset(live):
    write_log(live.TELEMETRY_LOG, 3)
    lock = Lock(live.db.db_path)
    asyncio.run(live.load_initial_state())
    lock.release()
    assert live.db.get_meta("ingest_offset") is None
    live.db.flush()
    assert len(stored(live.db)) == 3


def read_with_small_buffers(live, clock, monkeypatch, on_nap=lambda: None,
                              reader="load_initial_state", live_lag_bytes=0):
    """Read 30 events through 10-row buffers. Returns the seconds waited."""
    write_log(live.TELEMETRY_LOG, 30)
    monkeypatch.setattr(telemetry_db, "MAX_BUFFERED_ROWS", 10)
    monkeypatch.setattr(live, "LIVE_LAG_BYTES", live_lag_bytes)
    live.db._FLUSH_SIZE = 2
    start = clock.now

    async def nap(seconds):
        if seconds == 0.1:  # tail_log() has reached the end of the log
            raise asyncio.CancelledError
        clock.now += seconds
        on_nap()

    with monkeypatch.context() as mp:
        mp.setattr(live.asyncio, "sleep", nap)
        with contextlib.suppress(asyncio.CancelledError):
            asyncio.run(getattr(live, reader)())
    return clock.now - start


def test_startup_replay_waits_instead_of_dropping_rows(live, clock, monkeypatch):
    """Replay reads far faster than live ingest, so it could overflow the
    buffers within one retry delay."""
    lock = Lock(live.db.db_path)
    freed_at = clock.now + 100

    def on_nap():
        nonlocal lock
        if lock and clock.now >= freed_at:
            lock.release()
            lock = None

    waited = read_with_small_buffers(live, clock, monkeypatch, on_nap)
    assert 100 <= waited <= 160
    assert len(stored(live.db)) == 30
    assert live.db.write_health()["rows_dropped"] == 0
    assert live.db.get_meta("ingest_offset") == str(live.TELEMETRY_LOG.stat().st_size)


def test_tailer_waits_instead_of_dropping_rows(live, clock, monkeypatch):
    """After a long replay the tailer reads a backlog just as fast."""
    lock = Lock(live.db.db_path)
    freed_at = clock.now + 100

    def on_nap():
        nonlocal lock
        if lock and clock.now >= freed_at:
            lock.release()
            lock = None

    waited = read_with_small_buffers(live, clock, monkeypatch, on_nap, "tail_log")
    assert 100 <= waited <= 160
    live.db.flush()
    assert len(stored(live.db)) == 30
    assert live.db.write_health()["rows_dropped"] == 0


def test_tailer_wait_is_bounded(live, clock, monkeypatch):
    """Clients must not see a standstill for as long as the lock lasts."""
    lock = Lock(live.db.db_path)
    waited = read_with_small_buffers(live, clock, monkeypatch, reader="tail_log")
    assert waited == live.DB_WAIT_SECONDS
    assert live.log_tail.offset == live.TELEMETRY_LOG.stat().st_size
    lock.release()


@pytest.mark.parametrize("reader", ["load_initial_state", "tail_log"])
def test_a_lock_that_clears_late_in_the_wait_loses_no_rows(
        live, clock, monkeypatch, reader):
    """By then retries are a minute apart, and the next is due after the wait."""
    lock = Lock(live.db.db_path)
    freed_at = clock.now + 250

    def on_nap():
        nonlocal lock
        if lock and clock.now >= freed_at:
            assert live.db._retry_at > freed_at + 50  # else this tests nothing
            lock.release()
            lock = None

    waited = read_with_small_buffers(live, clock, monkeypatch, on_nap, reader)
    assert waited == live.DB_WAIT_SECONDS
    live.db.flush()
    assert len(stored(live.db)) == 30
    assert live.db.write_health()["rows_dropped"] == 0
    assert live._db_wait_deadline is None  # the next outage gets a full wait


def test_the_last_try_of_a_wait_is_not_repeated_for_every_line(
        live, clock, monkeypatch):
    """Each try can block for the whole busy_timeout."""
    lock = Lock(live.db.db_path)
    start, tries, real_flush = clock.now, [], live.db.flush

    def flush():
        tries.append(clock.now - start)
        real_flush()

    monkeypatch.setattr(live.db, "flush", flush)
    read_with_small_buffers(live, clock, monkeypatch, reader="tail_log")
    assert tries.count(live.DB_WAIT_SECONDS) == 1
    assert live.log_tail.offset == live.TELEMETRY_LOG.stat().st_size
    lock.release()


def test_tailer_does_not_wait_at_the_live_rate(live, clock, monkeypatch):
    """Nothing is gained: the unread lines go into the same buffers later, and
    clients would see the dashboard stand still."""
    lock = Lock(live.db.db_path)
    assert read_with_small_buffers(live, clock, monkeypatch, reader="tail_log",
                                   live_lag_bytes=10**6) == 0
    assert live.log_tail.offset == live.TELEMETRY_LOG.stat().st_size
    lock.release()


def test_tailer_does_not_repeat_a_wait_the_replay_gave_up(live, clock, monkeypatch):
    lock = Lock(live.db.db_path)
    assert read_with_small_buffers(live, clock, monkeypatch) == live.DB_WAIT_SECONDS
    live.log_tail.close()
    live.log_tail = None  # nothing is stored, so the tailer reads it all again
    # It lists the log directory: too slow to do for every line of a backlog.
    monkeypatch.setattr(live.LogTail, "unread", lambda self: pytest.fail("called"))
    waited = read_with_small_buffers(live, clock, monkeypatch, reader="tail_log")
    assert waited == 0
    assert live.log_tail.offset == live.TELEMETRY_LOG.stat().st_size
    lock.release()


def test_startup_wait_limit_applies_to_each_outage(live, clock, monkeypatch):
    """Two locks of 200 s are each within the limit, though not together."""
    lock, outages, freed_at = Lock(live.db.db_path), 1, clock.now + 200
    real_flush = live.db.flush

    def on_nap():
        nonlocal lock
        if lock and clock.now >= freed_at:
            lock.release()
            lock = None

    def flush_then_lock_again():
        nonlocal lock, outages, freed_at
        real_flush()
        if outages == 1:
            lock, outages, freed_at = Lock(live.db.db_path), 2, clock.now + 200

    monkeypatch.setattr(live.db, "flush", flush_then_lock_again)
    waited = read_with_small_buffers(live, clock, monkeypatch, on_nap)
    assert outages == 2 and waited > live.DB_WAIT_SECONDS
    assert live.db.write_health()["rows_dropped"] == 0
    assert len(stored(live.db)) == 30


def test_startup_gives_up_waiting_and_recovers_later(live, clock, monkeypatch):
    """The accepted result of a long outage: the oldest rows are lost and
    counted, and the offset moves on once the rest is stored."""
    lock = Lock(live.db.db_path)
    waited = read_with_small_buffers(live, clock, monkeypatch)
    assert waited == live.DB_WAIT_SECONDS
    health = live.db.write_health()
    assert health["db_write_ok"] is False
    assert health["rows_dropped"] == 60  # 20 each of events, tx_events, transactions
    assert live.db.get_meta("ingest_offset") is None

    newest = sorted(e[0] for e in live.db._event_buf)
    lock.release()
    run_one_cleanup(live)
    assert stored(live.db) == newest and len(newest) == 10
    assert live.db.write_health() == {
        "db_write_ok": True, "rows_buffered": 0, "rows_dropped": 60}
    assert live.db.get_meta("ingest_offset") == str(live.TELEMETRY_LOG.stat().st_size)


def test_state_message_reports_write_health(srv):
    assert srv.get_network_state()["db_health"] == {
        "db_write_ok": True, "rows_buffered": 0, "rows_dropped": 0}
