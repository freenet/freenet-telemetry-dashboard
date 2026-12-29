"""Read a JSONL log that another process appends to and rotates, losing no line.

The collector rotates logs.jsonl by renaming it to logs-<UTC time>.jsonl and
creating a new logs.jsonl. A position is therefore an inode plus a byte offset:
the offset alone says nothing once the name points at another file.
"""
import glob
import os
import time
from pathlib import Path


class LogTail:
    """Complete lines from `path`, continuing after (`inode`, `offset`).

    `inode` and `offset` always name the position just after the last line that
    readline() returned, so storing them resumes with the next line. An `inode`
    of None means the offset is in whatever file `path` names now.

    The collector occasionally writes torn lines containing raw bytes. A strict
    decode raises on those, which used to crash-loop the server until rotation
    carried the line away (5 outages, Aug 2-16 2026), so bad bytes are replaced.
    """

    def __init__(self, path, inode=None, offset=0, max_age_s=None):
        self.path = Path(path)
        self.inode = inode
        self.offset = offset
        self.max_age_s = max_age_s  # skip rotated files finished longer ago
        self.resumed = False  # True if open() found the stored position
        self._file = None
        self._finished = False  # nothing more will be written to this file

    def close(self):
        if self._file:
            self._file.close()
            self._file = None

    def open(self):
        """Open the file holding the stored position. False if there is no log yet."""
        while True:
            files = self._files()
            stored = self._index(files)
            if stored is not None:
                files = files[stored:]
            else:
                files = [f for f in files if f[0] == self.path]
            if not files:
                return False
            offset = self.offset if stored is not None or self.inode is None else 0
            resumed = stored is not None or 0 < offset <= files[0][1].st_size
            if self.max_age_s is not None:
                oldest = time.time() - self.max_age_s
                while len(files) > 1 and files[0][1].st_mtime < oldest:
                    print(f"Skipping {files[0][0]}: finished too long ago", flush=True)
                    del files[0]
                    offset = 0
            if self._open(*files[0], offset):
                self.resumed = resumed
                return True

    def readline(self):
        """The next complete line as text, or None if there is none yet."""
        if self._file is None and not self.open():
            return None
        while True:
            line = self._file.readline()
            if line.endswith(b"\n"):
                self.offset += len(line)
                return line.decode(errors="replace")

            # End of file, possibly after a half-written line.
            if os.fstat(self._file.fileno()).st_size < self.offset:
                print(f"{self.path} was truncated, reading it from the start", flush=True)
                self._file.seek(0)
                self.offset = 0
            elif self._finished:
                if line:
                    self.offset += len(line)
                    return line.decode(errors="replace")
                if not self._open_next():
                    return None
            else:
                self._file.seek(self.offset)
                if not self._rotated():
                    return None
                # Go round again: lines may have been written between the read
                # that found the end and the rename.
                self._finished = True

    def end(self):
        """(inode, size) of the newest log file as it is now."""
        files = self._files()
        st = files[-1][1] if files else os.fstat(self._file.fileno())
        return st.st_ino, st.st_size

    def unread(self):
        """Roughly the bytes from the position to the end of the newest log file.

        Lists the log directory. If the current file was deleted, only the log
        itself counts.
        """
        files = self._files()
        current = self._index(files)
        if current is None:  # no file yet, or deleted while we were reading it
            return sum(st.st_size for path, st in files if path == self.path)
        return sum(st.st_size for _, st in files[current:]) - self.offset

    def _open(self, path, st, offset):
        """False if `path` was renamed or deleted since `st` was taken."""
        try:
            f = open(path, "rb")
        except FileNotFoundError:
            return False
        if os.fstat(f.fileno()).st_ino != st.st_ino:
            f.close()
            return False
        if offset > os.fstat(f.fileno()).st_size:
            offset = 0  # truncated since the position was stored
        if offset:
            f.seek(offset - 1)
            if f.read(1) != b"\n":
                f.readline()  # the rest of a line we are in the middle of
            offset = f.tell()
        self.close()
        self._file = f
        self._finished = False
        self.inode = st.st_ino
        self.offset = offset
        return True

    def _rotated(self):
        log = self._stat(self.path)
        # None: renamed, and the new file is not there yet.
        return log is not None and log.st_ino != self.inode

    def _open_next(self):
        files = self._files()
        current = self._index(files)
        if current is not None:
            following = files[current + 1:]
        else:
            # Deleted while we were reading it: go on with the first file that
            # was written to after it.
            finished = os.fstat(self._file.fileno()).st_mtime_ns
            following = [f for f in files
                         if f[0] == self.path or f[1].st_mtime_ns > finished]
        if not following or not self._open(*following[0], 0):
            return False  # in the middle of a rotation; the next call looks again
        print(f"Log rotated, now reading {following[0][0]} (inode {self.inode})", flush=True)
        return True

    def _files(self):
        """(path, stat) of the rotated logs, oldest first, then of the log itself."""
        pattern = f"{glob.escape(self.path.stem)}-[0-9]*{self.path.suffix}"
        while True:
            before = self._stat(self.path)
            files = [(path, self._stat(path))
                     for path in [*sorted(self.path.parent.glob(pattern)), self.path]]
            files = [f for f in files if f[1]]
            log = files[-1][1] if files and files[-1][0] == self.path else None
            # A rotation meanwhile would leave a file out of the list: try again.
            if (before and before.st_ino) == (log and log.st_ino):
                return files

    @staticmethod
    def _stat(path):
        try:
            return os.stat(path)
        except FileNotFoundError:
            return None

    def _index(self, files):
        return next((i for i, (_, st) in enumerate(files) if st.st_ino == self.inode), None)
