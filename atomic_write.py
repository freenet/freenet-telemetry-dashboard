"""Replace a file's contents so that a crash leaves the old or the new version."""
import os
import tempfile


def atomic_write(path, data):
    """Write bytes to `path` through a temporary file in the same directory.

    The file keeps its mode and, where permitted, its owner: the server runs as
    root in a directory that belongs to someone else.
    """
    path = os.path.realpath(path)  # replace a symlink's target, not the link
    directory, name = os.path.split(path)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=f".{name}.")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        mode = 0o644
        try:
            old = os.stat(path)
        except FileNotFoundError:
            pass
        else:
            mode = old.st_mode & 0o777
            try:
                os.chown(tmp, old.st_uid, old.st_gid)
            except PermissionError:
                pass
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    except BaseException:
        os.unlink(tmp)
        raise
