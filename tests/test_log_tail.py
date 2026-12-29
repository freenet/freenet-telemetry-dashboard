"""LogTail cases that need a precise interleaving with the writer."""
import os

import pytest

from log_tail import LogTail


@pytest.fixture
def log(tmp_path):
    path = tmp_path / "logs.jsonl"
    path.touch()
    return path


def write(path, text):
    with open(path, "a") as f:
        f.write(text)


def rename(path, hour):
    rotated = path.with_name(f"logs-2026-12-22T{hour:02}-00-00.000.jsonl")
    os.rename(path, rotated)
    return rotated


def drain(tail):
    return list(iter(tail.readline, None))


def test_nothing_is_read_before_the_log_exists(tmp_path):
    tail = LogTail(tmp_path / "logs.jsonl")
    assert tail.readline() is None
    write(tmp_path / "logs.jsonl", "a\n")
    assert drain(tail) == ["a\n"]


def test_a_line_written_just_before_the_rename_is_read(log, monkeypatch):
    write(log, "a\n")
    tail = LogTail(log)
    assert drain(tail) == ["a\n"]
    real = tail._rotated

    def write_and_rotate_first():
        # The tailer has just hit the end of the file.
        monkeypatch.setattr(tail, "_rotated", real)
        write(log, "b\n")
        rename(log, 1)
        write(log, "c\n")
        return real()

    monkeypatch.setattr(tail, "_rotated", write_and_rotate_first)
    assert drain(tail) == ["b\n", "c\n"]


def test_the_gap_between_rename_and_create(log):
    write(log, "a\n")
    tail = LogTail(log)
    assert drain(tail) == ["a\n"]
    write(log, "b\n")
    rename(log, 1)
    assert drain(tail) == ["b\n"]
    write(log, "c\n")
    assert drain(tail) == ["c\n"]


def test_several_rotations_are_read_in_order(log):
    write(log, "a\n")
    tail = LogTail(log)
    assert drain(tail) == ["a\n"]
    for hour, text in enumerate(["b\n", "c\n", "d\n"]):
        write(log, text)
        rename(log, hour)
    write(log, "e\n")
    assert drain(tail) == ["b\n", "c\n", "d\n", "e\n"]


def test_a_finished_file_that_was_deleted_is_followed_by_the_log(log):
    write(log, "a\n")
    tail = LogTail(log)
    assert drain(tail) == ["a\n"]
    write(log, "b\n")
    rename(log, 1).unlink()
    write(log, "c\n")
    assert drain(tail) == ["b\n", "c\n"]


def test_a_deleted_file_is_followed_by_the_next_rotated_one(log):
    write(log, "old\n")
    os.utime(rename(log, 1), (0, 0))  # read long ago, must not come back
    write(log, "a\n")
    os.utime(log, (100, 100))
    tail = LogTail(log)
    assert drain(tail) == ["a\n"]
    rename(log, 2).unlink()
    assert drain(tail) == []  # the gap before the new file appears
    write(log, "b\n")
    rename(log, 3)
    write(log, "c\n")
    assert drain(tail) == ["b\n", "c\n"]


@pytest.mark.parametrize("moment", ["while listing", "before opening"])
def test_a_rotation_during_open_loses_nothing(log, monkeypatch, moment):
    write(log, "a\nb\n")
    inode = log.stat().st_ino
    tail = LogTail(log, inode=inode, offset=2)
    name = "_stat" if moment == "while listing" else "_open"
    real = getattr(tail, name)
    calls = []

    def rotate_first(*args):
        calls.append(args)
        # When listing, the second look at the log comes after the glob.
        if len(calls) == (2 if name == "_stat" else 1):
            rename(log, 1)
            write(log, "c\n")
        return real(*args)

    monkeypatch.setattr(tail, name, rotate_first)
    assert drain(tail) == ["b\n", "c\n"]
    assert tail.resumed


def test_a_finished_file_may_end_without_a_newline(log):
    write(log, "a\nb")
    tail = LogTail(log)
    assert drain(tail) == ["a\n"]
    rename(log, 1)
    write(log, "c\n")
    assert drain(tail) == ["b", "c\n"]


def test_a_stored_position_resumes_exactly(log):
    write(log, "a\nb\nc\n")
    first = LogTail(log)
    assert first.readline() == "a\n"
    second = LogTail(log, inode=first.inode, offset=first.offset)
    assert drain(second) == ["b\n", "c\n"]
    assert second.resumed


def test_an_unknown_inode_reads_the_whole_log(log):
    write(log, "a\nb\n")
    tail = LogTail(log, inode=1, offset=2)
    assert drain(tail) == ["a\n", "b\n"]
    assert not tail.resumed


def test_rotated_files_past_the_age_limit_are_skipped(log):
    write(log, "a\nb\n")
    inode = log.stat().st_ino
    os.utime(rename(log, 1), (0, 0))
    write(log, "c\n")
    rename(log, 2)
    write(log, "d\n")
    tail = LogTail(log, inode=inode, offset=2, max_age_s=3600)
    assert drain(tail) == ["c\n", "d\n"]
    assert tail.resumed


def test_unread_counts_every_byte_after_the_position(log):
    tail = LogTail(log.with_name("none-yet.jsonl"))
    assert tail.unread() == 0

    write(log, "a\nbb\n")
    tail = LogTail(log)
    assert tail.unread() == 5
    tail.readline()
    assert tail.unread() == 3
    rotated = rename(log, 1)
    assert tail.unread() == 3
    write(log, "cccc\n")
    assert tail.unread() == 8
    rotated.unlink()  # still open here, but its size is not worth knowing
    assert tail.unread() == 5
    assert drain(tail) == ["bb\n", "cccc\n"]
    assert tail.unread() == 0
