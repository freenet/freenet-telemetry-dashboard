"""No telemetry line is lost across a restart, a log rotation or a truncation.

These drive the server's own replay, tailer and cleanup over a real file. The
collector rotates the way lumberjack does: rename logs.jsonl to
logs-<UTC time>.jsonl, then create a new logs.jsonl.
"""
import asyncio
import os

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
    """The server on a scratch log; `ingest.seen` lists the records it processed."""
    srv.seen = []
    srv.log = tmp_path / "logs.jsonl"

    def process_record(record, store_history=True):
        n = int(record["timeUnixNano"])
        srv.seen.append(n)
        srv.db.insert_event({"timestamp": n, "event_type": "test"})

    monkeypatch.setattr(srv, "TELEMETRY_LOG", srv.log)
    monkeypatch.setattr(srv, "process_record", process_record)
    monkeypatch.setattr(srv, "CLEANUP_INTERVAL_SECONDS", 0)
    # Left to run, it would prune the tiny test timestamps.
    monkeypatch.setattr(srv.db, "prune", lambda: 0)
    yield srv
    del srv.seen, srv.log


async def until(condition, timeout=3):
    async with asyncio.timeout(timeout):
        while not condition():
            await asyncio.sleep(0.01)


async def settle():
    """Long enough for the idle tailer to poll the log again."""
    await asyncio.sleep(0.3)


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
        await settle()
        append(ingest.log, 3)
        await settle()
        await stop(tailer)
    asyncio.run(scenario())
    assert ingest.seen == [1, 2, 3]


def test_rotation_loses_neither_the_old_tail_nor_the_new_head(ingest):
    async def scenario():
        append(ingest.log, 1)
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        await settle()
        append(ingest.log, 2, 3)
        rotate(ingest.log)
        append(ingest.log, 4)
        await settle()
        append(ingest.log, 5)
        await settle()
        await stop(tailer)
    asyncio.run(scenario())
    assert ingest.seen == [1, 2, 3, 4, 5]


def test_truncation_in_place_restarts_from_the_top(ingest):
    async def scenario():
        append(ingest.log, 1, 2, 3)
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        await settle()
        os.truncate(ingest.log, 0)
        append(ingest.log, 4)
        await settle()
        await stop(tailer)
    asyncio.run(scenario())
    assert ingest.seen == [1, 2, 3, 4]


def test_a_half_written_line_is_read_once_it_is_complete(ingest):
    async def scenario():
        append(ingest.log, 1)
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        await settle()
        with open(ingest.log, "ab", buffering=0) as f:
            f.write(line(2)[:20])
            await settle()
            f.write(line(2)[20:])
            await settle()
        await stop(tailer)
    asyncio.run(scenario())
    assert ingest.seen == [1, 2]


def test_cleanup_stores_what_was_processed_not_the_file_size(ingest):
    async def scenario():
        append(ingest.log, 1)
        await ingest.load_initial_state()
        append(ingest.log, 2)  # written, but nothing has read it yet
        cleanup = asyncio.create_task(ingest.periodic_cleanup())
        await asyncio.sleep(0.05)
        await stop(cleanup)
    asyncio.run(scenario())
    assert restart_with_no_live_phase(ingest) == [2]


def test_cleanup_position_follows_the_tailer(ingest):
    async def scenario():
        append(ingest.log, 1)
        await ingest.load_initial_state()
        tailer = asyncio.create_task(ingest.tail_log())
        await settle()
        append(ingest.log, 2)
        await until(lambda: 2 in ingest.seen)
        cleanup = asyncio.create_task(ingest.periodic_cleanup())
        await asyncio.sleep(0.05)
        await stop(cleanup, tailer)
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
        await settle()
        with open(ingest.log, "ab") as f:
            f.write(b"\xff\xfe torn \x80\n")
        append(ingest.log, 3)
        await settle()
        await stop(tailer)
    asyncio.run(scenario())
    assert ingest.seen == [1, 2, 3]
