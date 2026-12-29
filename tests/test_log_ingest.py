"""No telemetry line is lost across a restart, a log rotation or a truncation.

These drive the server's own replay, tailer and cleanup over a real file. The
collector rotates the way lumberjack does: rename logs.jsonl to
logs-<UTC time>.jsonl, then create a new logs.jsonl.
"""
import asyncio
import os
import sqlite3
import time

import orjson
import pytest


def line(n):
    record = {"timeUnixNano": str(n), "attributes": [], "body": {}}
    return orjson.dumps(
        {"resourceLogs": [{"scopeLogs": [{"logRecords": [record]}]}]}) + b"\n"


def append(path, *numbers):
    with open(path, "ab") as f:
        for n in numbers:
            f.write(line(n))


def rotate(path, stamp="2026-12-22T07-02-39.614"):
    rotated = path.with_name(f"{path.stem}-{stamp}{path.suffix}")
    os.rename(path, rotated)
    path.touch()
    return rotated


@pytest.fixture
def ingest(srv, tmp_path, monkeypatch):
    """The server on a scratch log, with the parsing of records stubbed out.

    `seen` lists the records it processed, `cleanups` counts finished cleanups.
    Record n leaves n behind as the state of contract "c".
    """
    srv.seen = []
    srv.cleanups = 0
    srv.log = tmp_path / "logs.jsonl"

    def process_record(record, store_history=True):
        n = int(record["timeUnixNano"])
        srv.seen.append(n)
        srv.contract_states["c"] = {"peer": {"hash": n, "timestamp": n}}
        srv.db.insert_event({"timestamp": n, "event_type": "test"})

    def prune():
        # The last step of a cleanup. The real one would delete the tiny test
        # timestamps.
        srv.cleanups += 1

    monkeypatch.setattr(srv, "TELEMETRY_LOG", srv.log)
    monkeypatch.setattr(srv, "process_record", process_record)
    monkeypatch.setattr(srv, "CLEANUP_INTERVAL_SECONDS", 0.01)
    monkeypatch.setattr(srv.db, "prune", prune)
    yield srv
    del srv.seen, srv.cleanups, srv.log


async def until(condition, timeout=10):
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.01)


async def until_seen(srv, *numbers):
    await until(lambda: len(srv.seen) >= len(numbers))
    assert srv.seen == list(numbers)


async def clean_up(srv):
    before = srv.cleanups
    cleanup = asyncio.create_task(srv.periodic_cleanup())
    await until(lambda: srv.cleanups > before)
    await stop(cleanup)


async def stop(*tasks):
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


def restart_with_no_live_phase(srv):
    srv.seen.clear()
    asyncio.run(srv.load_initial_state())
    return srv.seen


def test_resume_at_a_line_boundary_keeps_the_first_new_line(ingest):
    append(ingest.log, 1, 2)
    asyncio.run(ingest.load_initial_state())
    append(ingest.log, 3, 4)
    assert restart_with_no_live_phase(ingest) == [3, 4]


def test_resume_inside_a_line_skips_only_the_rest_of_that_line(ingest):
    append(ingest.log, 1, 2, 3)
    asyncio.run(ingest.load_initial_state())
    ingest.db.set_meta("ingest_offset", len(line(1)) + 5)
    assert restart_with_no_live_phase(ingest) == [3]


def test_lines_written_between_replay_and_tailing_are_read(ingest):
    async def scenario():
        append(ingest.log, 1)
        await ingest.load_initial_state()
        append(ingest.log, 2)
        tailer = asyncio.create_task(ingest.tail_log())
        await until_seen(ingest, 1, 2)
        append(ingest.log, 3)
        await until_seen(ingest, 1, 2, 3)
        await stop(tailer)
    asyncio.run(scenario())
    assert ingest.seen == [1, 2, 3]


def test_rotation_loses_neither_the_old_tail_nor_the_new_head(ingest):
    async def scenario():
        append(ingest.log, 1)
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        await until_seen(ingest, 1)
        append(ingest.log, 2, 3)
        rotate(ingest.log)
        append(ingest.log, 4)
        await until_seen(ingest, 1, 2, 3, 4)
        append(ingest.log, 5)
        await until_seen(ingest, 1, 2, 3, 4, 5)
        await stop(tailer)
    asyncio.run(scenario())
    assert ingest.seen == [1, 2, 3, 4, 5]


def test_truncation_in_place_restarts_from_the_top(ingest):
    async def scenario():
        append(ingest.log, 1, 2, 3)
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        await until_seen(ingest, 1, 2, 3)
        os.truncate(ingest.log, 0)
        append(ingest.log, 4)
        await until_seen(ingest, 1, 2, 3, 4)
        await stop(tailer)
    asyncio.run(scenario())
    assert ingest.seen == [1, 2, 3, 4]


def test_a_half_written_line_is_read_once_it_is_complete(ingest):
    async def scenario():
        append(ingest.log, 1)
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        await until_seen(ingest, 1)
        with open(ingest.log, "ab", buffering=0) as f:
            f.write(line(2)[:20])
            await asyncio.sleep(0.3)  # the tailer polls every 0.1 s
            assert ingest.seen == [1]
            f.write(line(2)[20:])
            await until_seen(ingest, 1, 2)
        await stop(tailer)
    asyncio.run(scenario())
    assert ingest.seen == [1, 2]


def test_cleanup_stores_what_was_processed_not_the_file_size(ingest):
    async def scenario():
        append(ingest.log, 1)
        await ingest.load_initial_state()
        append(ingest.log, 2)  # written, but nothing has read it yet
        await clean_up(ingest)
    asyncio.run(scenario())
    assert restart_with_no_live_phase(ingest) == [2]


def test_cleanup_position_follows_the_tailer(ingest):
    async def scenario():
        append(ingest.log, 1)
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        await until_seen(ingest, 1)
        append(ingest.log, 2)
        await until_seen(ingest, 1, 2)
        await clean_up(ingest)
        await stop(tailer)
    asyncio.run(scenario())
    append(ingest.log, 3)
    assert restart_with_no_live_phase(ingest) == [3]


def test_restart_across_a_rotation_finishes_the_old_file_first(ingest):
    append(ingest.log, 1)
    asyncio.run(ingest.load_initial_state())
    append(ingest.log, 2)
    rotate(ingest.log)
    # Larger than the stored offset, which must not be applied to this file.
    append(ingest.log, 3, 4, 5)
    assert restart_with_no_live_phase(ingest) == [2, 3, 4, 5]


def test_a_bad_byte_inside_a_string_does_not_cost_the_line(ingest):
    good = line(2).replace(b'"body":{}', b'"body":"\xff"')
    append(ingest.log, 1)
    with open(ingest.log, "ab") as f:
        f.write(good)
    asyncio.run(ingest.load_initial_state())
    assert ingest.seen == [1, 2]


def test_replay_stops_at_the_end_seen_at_startup(ingest, monkeypatch):
    real = ingest.process_record

    def process_and_append(record, store_history=True):
        real(record, store_history)
        append(ingest.log, len(ingest.seen) + 1)  # the log never stops growing

    append(ingest.log, 1)
    monkeypatch.setattr(ingest, "process_record", process_and_append)
    asyncio.run(ingest.load_initial_state())
    assert ingest.seen == [1]


def test_offset_from_an_older_server_is_used_without_an_inode(ingest):
    append(ingest.log, 1, 2)
    asyncio.run(ingest.load_initial_state())
    # As left by a rollback: a new offset beside an outdated ingest_position.
    ingest.db.set_meta("ingest_position", f"999999:{2 * len(line(1))}")
    ingest.db.set_meta("ingest_offset", len(line(1)))
    assert restart_with_no_live_phase(ingest) == [2]


def test_restart_after_truncation_reads_the_whole_new_content(ingest):
    append(ingest.log, 1, 2, 3)
    asyncio.run(ingest.load_initial_state())
    os.truncate(ingest.log, 0)
    append(ingest.log, 4)
    assert restart_with_no_live_phase(ingest) == [4]


def test_corrupt_bytes_are_skipped(ingest):
    async def scenario():
        append(ingest.log, 1)
        with open(ingest.log, "ab") as f:
            f.write(b"\xff\xfe torn \x80\n")
        append(ingest.log, 2)
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        await until_seen(ingest, 1, 2)
        with open(ingest.log, "ab") as f:
            f.write(b"\xff\xfe torn \x80\n")
        append(ingest.log, 3)
        await until_seen(ingest, 1, 2, 3)
        await stop(tailer)
    asyncio.run(scenario())
    assert ingest.seen == [1, 2, 3]


def test_the_position_is_never_ahead_of_the_snapshots(ingest, monkeypatch):
    """Pruning can take seconds, and a stop in it kills the process."""
    stored = []
    real = ingest.db.prune

    def prune():
        stored.append((int(ingest.db.get_meta("ingest_offset")),
                       orjson.loads(ingest.db.get_meta("contract_states"))))
        real()

    async def scenario():
        append(ingest.log, 1)
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        append(ingest.log, 2)
        await until_seen(ingest, 1, 2)
        await clean_up(ingest)
        await stop(tailer)

    monkeypatch.setattr(ingest.db, "prune", prune)
    asyncio.run(scenario())
    offset, states = stored[0]
    assert offset == 2 * len(line(1))
    assert states["c"]["peer"]["hash"] == 2


def test_replay_stores_its_snapshots_with_its_position(ingest):
    ingest.contract_states["other"] = {"peer": {"hash": "x", "timestamp": 1}}
    append(ingest.log, 1)
    asyncio.run(ingest.load_initial_state())
    append(ingest.log, 2)
    ingest.contract_states.clear()
    restart_with_no_live_phase(ingest)
    # Killed before the first cleanup: both the restored and the replayed state
    # must be there for the next start.
    states = orjson.loads(ingest.db.get_meta("contract_states"))
    assert states["other"]["peer"]["hash"] == "x"
    assert states["c"]["peer"]["hash"] == 2


def test_what_a_locked_db_did_not_store_is_replayed(ingest):
    append(ingest.log, 1)
    ingest.db.conn.execute("PRAGMA busy_timeout=0")
    lock = sqlite3.connect(ingest.db.db_path, isolation_level=None)

    async def scenario():
        await ingest.load_initial_state()
        append(ingest.log, 2)
        tail = asyncio.create_task(ingest.tail_log())
        await until_seen(ingest, 1, 2)
        lock.execute("BEGIN IMMEDIATE")
        ingest.save_restart_state()
        await stop(tail)

    asyncio.run(scenario())
    lock.close()
    # The process ends here, and with it the rows it still held.
    for buffered in ingest.db._buffers():
        buffered.clear()
    assert restart_with_no_live_phase(ingest) == [2]


def test_old_records_go_to_the_db_only_when_resuming(ingest, monkeypatch):
    stored = {}
    real = ingest.process_record

    def process_record(record, store_history=True):
        stored[int(record["timeUnixNano"])] = store_history
        real(record, store_history)

    monkeypatch.setattr(ingest, "process_record", process_record)
    recent = time.time_ns()
    append(ingest.log, 1, recent)
    asyncio.run(ingest.load_initial_state())
    append(ingest.log, 2)
    asyncio.run(ingest.load_initial_state())
    assert stored == {1: False, recent: True, 2: True}


def test_a_long_outage_skips_rotated_files_older_than_the_history(ingest):
    append(ingest.log, 1)
    asyncio.run(ingest.load_initial_state())
    append(ingest.log, 2)
    long_ago = time.time() - 3 * 3600
    os.utime(rotate(ingest.log, "2026-12-22T07-00-00.000"), (long_ago, long_ago))
    append(ingest.log, 3)
    an_hour_ago = time.time() - 3600
    os.utime(rotate(ingest.log, "2026-12-22T09-00-00.000"), (an_hour_ago, an_hour_ago))
    append(ingest.log, 4)
    assert restart_with_no_live_phase(ingest) == [3, 4]


def test_starting_before_the_log_exists(ingest):
    async def scenario():
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        await asyncio.sleep(0)
        append(ingest.log, 1)
        await until_seen(ingest, 1)
        await stop(tailer)
    asyncio.run(scenario())


def test_a_line_is_processed_whole_before_its_events_go_out(ingest, monkeypatch):
    realtime = sorted(ingest.REALTIME_EVENT_TYPES)[0]
    events = [{"type": "resource"}, {"type": "check"},
              {"event_type": realtime}, {"event_type": "not realtime"}]
    processed, sent = [], []

    def process_record(record, store_history=True):
        event = events[int(record["timeUnixNano"])]
        processed.append(event)
        return event

    async def send(event):
        # A cleanup may run here and store a position after this whole line.
        assert processed == events
        sent.append(event)

    async def scenario():
        ingest.log.touch()
        await ingest.load_initial_state()
        with open(ingest.log, "ab") as f:
            f.write(orjson.dumps({"resourceLogs": [{"scopeLogs": [{"logRecords": [
                {"timeUnixNano": str(i)} for i in range(len(events))]}]}]}) + b"\n")
        tailer = asyncio.create_task(ingest.tail_log())
        await until(lambda: len(sent) >= 3)
        await stop(tailer)

    monkeypatch.setattr(ingest, "process_record", process_record)
    monkeypatch.setattr(ingest, "broadcast", send)
    monkeypatch.setattr(ingest, "buffer_event", send)
    asyncio.run(scenario())
    assert sent == events[:3]
