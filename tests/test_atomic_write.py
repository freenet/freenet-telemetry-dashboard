"""A failed or interrupted save never damages the file it was replacing."""
import json
import os
import stat

import pytest

import extract_version_history
from atomic_write import atomic_write


def fail_on_replace(monkeypatch):
    def refuse(src, dst):
        raise OSError("disk trouble")
    monkeypatch.setattr(os, "replace", refuse)


def test_a_failed_write_keeps_the_old_file_and_no_leftovers(tmp_path, monkeypatch):
    path = tmp_path / "f.json"
    path.write_bytes(b"old")
    fail_on_replace(monkeypatch)
    with pytest.raises(OSError):
        atomic_write(path, b"new")
    assert path.read_bytes() == b"old"
    assert os.listdir(tmp_path) == ["f.json"]


def test_the_mode_is_kept_and_a_new_file_is_readable_by_the_web_server(tmp_path):
    path = tmp_path / "f.json"
    atomic_write(path, b"1")
    assert stat.S_IMODE(path.stat().st_mode) == 0o644
    path.chmod(0o664)
    atomic_write(path, b"2")
    assert stat.S_IMODE(path.stat().st_mode) == 0o664
    assert path.read_bytes() == b"2"


@pytest.mark.parametrize("permitted", [True, False])
def test_the_owner_is_kept_where_permitted(tmp_path, monkeypatch, permitted):
    path = tmp_path / "f.json"
    path.write_bytes(b"old")
    calls = []

    def chown(target, uid, gid):
        calls.append((uid, gid))
        if not permitted:
            raise PermissionError

    monkeypatch.setattr(os, "chown", chown)
    owner = path.stat().st_uid, path.stat().st_gid
    atomic_write(path, b"new")
    assert calls == [owner]
    assert path.read_bytes() == b"new"


def test_a_symlink_stays_a_symlink(tmp_path):
    target = tmp_path / "target"
    target.write_bytes(b"old")
    link = tmp_path / "link"
    link.symlink_to(target)
    atomic_write(link, b"new")
    assert link.is_symlink()
    assert target.read_bytes() == b"new"


def test_peer_names_survive_a_save_that_fails(srv, tmp_path, monkeypatch):
    path = tmp_path / "peer_names.json"
    monkeypatch.setattr(srv, "PEER_NAMES_FILE", path)
    monkeypatch.setattr(srv, "peer_names", {"a": "Alice"})
    srv.save_peer_names()
    fail_on_replace(monkeypatch)
    monkeypatch.setattr(srv, "peer_names", {"a": "Alice", "b": "Bob"})
    srv.save_peer_names()
    assert json.loads(path.read_text()) == {"a": "Alice"}


def test_version_history_survives_an_extraction_that_fails(tmp_path, monkeypatch):
    output = tmp_path / "version_history.json"
    output.write_text("old")
    (tmp_path / "logs.jsonl").touch()
    monkeypatch.setattr(extract_version_history, "TELEMETRY_DIR", str(tmp_path))
    monkeypatch.setattr(extract_version_history, "OUTPUT_FILE", str(output))
    fail_on_replace(monkeypatch)
    with pytest.raises(OSError):
        extract_version_history.main()
    assert output.read_text() == "old"
