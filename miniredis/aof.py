"""Append-only file persistence.

Every write command is appended to the file in RESP format, exactly like Redis
does. On start the file is replayed. Relative expirations (EXPIRE, SET ... EX)
are rewritten as absolute PEXPIREAT so a replay a day later does not resurrect
keys that should be gone.

`rewrite()` compacts the file: it writes the current dataset as the minimal set
of commands into a temporary file and atomically replaces the old one.
"""

from __future__ import annotations

import os
import time
from collections import deque
from pathlib import Path

from .protocol import Parser, encode_command
from .store import Store

RELATIVE_EXPIRE = {b"EXPIRE", b"PEXPIRE"}


class AOF:
    def __init__(self, path: str | Path, fsync: str = "everysec"):
        if fsync not in ("always", "everysec", "no"):
            raise ValueError("fsync must be always, everysec or no")
        self.path = Path(path)
        self.fsync = fsync
        self._fh = None
        self._last_sync = time.monotonic()
        self._dirty = False

    def open(self) -> None:
        self._fh = self.path.open("ab")

    def close(self) -> None:
        if self._fh:
            self.flush(force=True)
            self._fh.close()
            self._fh = None

    # --- writing -----------------------------------------------------------
    def log(self, args: list[bytes], store: Store) -> None:
        if self._fh is None:
            return
        name = args[0].upper()
        if name in RELATIVE_EXPIRE or (name == b"SET" and any(a.upper() in (b"EX", b"PX") for a in args[3:])):
            records = self._absolutize(args, store)
        else:
            records = [args]
        for rec in records:
            self._fh.write(encode_command(rec))
        self._dirty = True
        if self.fsync == "always":
            self.flush(force=True)

    @staticmethod
    def _absolutize(args: list[bytes], store: Store) -> list[list[bytes]]:
        key = args[1]
        deadline = store.expires.get(key)
        if args[0].upper() == b"SET":
            plain = [args[0], key, args[2]]
            it = iter(args[3:])
            for opt in it:
                if opt.upper() in (b"EX", b"PX"):
                    next(it, None)
                elif opt.upper() not in (b"NX", b"XX", b"GET"):
                    plain.append(opt)
            out = [plain]
        else:
            out = []
        if deadline is not None:
            out.append([b"PEXPIREAT", key, str(deadline).encode()])
        elif args[0].upper() != b"SET":
            out.append([b"DEL", key])  # expire in the past == delete
        return out

    def flush(self, force: bool = False) -> None:
        if self._fh is None or not self._dirty:
            return
        if force or self.fsync == "always" or (
            self.fsync == "everysec" and time.monotonic() - self._last_sync >= 1
        ):
            self._fh.flush()
            if self.fsync != "no":
                os.fsync(self._fh.fileno())
            self._last_sync = time.monotonic()
            self._dirty = False
        else:
            self._fh.flush()

    # --- loading -----------------------------------------------------------
    def load(self, execute) -> int:
        """Replay the file through `execute(args)`. Returns the number of commands."""
        if not self.path.exists():
            return 0
        parser = Parser()
        count = 0
        with self.path.open("rb") as fh:
            while chunk := fh.read(1 << 16):
                parser.feed(chunk)
                for args in parser.commands():
                    execute(args)
                    count += 1
        return count

    # --- compaction --------------------------------------------------------
    def rewrite(self, store: Store) -> int:
        tmp = self.path.with_suffix(self.path.suffix + ".rewrite")
        written = 0
        with tmp.open("wb") as out:
            for key in store.keys():
                value = store.data[key]
                if isinstance(value, bytes):
                    cmd = [b"SET", key, value]
                elif isinstance(value, deque):
                    cmd = [b"RPUSH", key, *value]
                elif isinstance(value, dict):
                    cmd = [b"HSET", key, *[x for kv in value.items() for x in kv]]
                elif isinstance(value, set):
                    cmd = [b"SADD", key, *sorted(value)]
                else:  # pragma: no cover
                    continue
                out.write(encode_command(cmd))
                if key in store.expires:
                    out.write(encode_command([b"PEXPIREAT", key, str(store.expires[key]).encode()]))
                written += 1
            out.flush()
            os.fsync(out.fileno())
        was_open = self._fh is not None
        if was_open:
            self._fh.close()
        os.replace(tmp, self.path)
        if was_open:
            self.open()
        return written
