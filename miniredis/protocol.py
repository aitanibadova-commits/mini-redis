"""RESP2 — the Redis serialization protocol.

https://redis.io/docs/latest/develop/reference/protocol-spec/

The parser is incremental: feed it whatever bytes arrived from the socket and pull
out complete commands. A command split across several TCP packets, or several
commands in one packet (pipelining), are both handled.
"""

from __future__ import annotations

from collections.abc import Iterable

CRLF = b"\r\n"
MAX_BULK = 512 * 1024 * 1024  # same limit as real Redis
MAX_INLINE = 64 * 1024


class ProtocolError(Exception):
    pass


class Parser:
    def __init__(self) -> None:
        self._buf = bytearray()

    def feed(self, data: bytes) -> None:
        self._buf += data

    def commands(self) -> list[list[bytes]]:
        """Return every complete command currently in the buffer."""
        out = []
        while True:
            cmd = self._next()
            if cmd is None:
                return out
            if cmd:  # empty inline lines are ignored, like Redis does
                out.append(cmd)

    def _next(self) -> list[bytes] | None:
        buf = self._buf
        if not buf:
            return None
        if buf[0:1] != b"*":
            return self._inline()

        end = buf.find(CRLF)
        if end == -1:
            return None
        try:
            count = int(buf[1:end])
        except ValueError:
            raise ProtocolError("invalid multibulk length") from None
        pos = end + 2
        args = []
        for _ in range(max(count, 0)):
            if pos >= len(buf):
                return None
            if buf[pos:pos + 1] != b"$":
                raise ProtocolError(f"expected '$', got '{chr(buf[pos])}'")
            end = buf.find(CRLF, pos)
            if end == -1:
                return None
            try:
                size = int(buf[pos + 1:end])
            except ValueError:
                raise ProtocolError("invalid bulk length") from None
            if size < 0 or size > MAX_BULK:
                raise ProtocolError("invalid bulk length")
            start = end + 2
            if len(buf) < start + size + 2:
                return None
            args.append(bytes(buf[start:start + size]))
            pos = start + size + 2
        del buf[:pos]
        return args

    def _inline(self) -> list[bytes] | None:
        """Plain-text commands, e.g. typed into `telnet` or `nc`: "SET a 1\\r\\n"."""
        end = self._buf.find(b"\n")
        if end == -1:
            if len(self._buf) > MAX_INLINE:
                raise ProtocolError("too big inline request")
            return None
        line = bytes(self._buf[:end]).rstrip(b"\r")
        del self._buf[:end + 1]
        return line.split()


# --- encoding ------------------------------------------------------------------

class SimpleString(str):
    """Marks a reply that must go out as +OK rather than as a bulk string."""


class Error(Exception):
    def __init__(self, message: str, prefix: str = "ERR"):
        super().__init__(message)
        self.prefix = prefix

    def __str__(self) -> str:
        return f"{self.prefix} {self.args[0]}"


OK = SimpleString("OK")
PONG = SimpleString("PONG")
QUEUED = SimpleString("QUEUED")


def encode(value) -> bytes:
    if isinstance(value, SimpleString):
        return b"+" + value.encode() + CRLF
    if isinstance(value, Error):
        return b"-" + str(value).encode() + CRLF
    if value is None:
        return b"$-1\r\n"
    if isinstance(value, bool):
        return b":1\r\n" if value else b":0\r\n"
    if isinstance(value, int):
        return b":" + str(value).encode() + CRLF
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, (bytes, bytearray)):
        return b"$" + str(len(value)).encode() + CRLF + bytes(value) + CRLF
    if isinstance(value, float):
        return encode(repr(value).encode())
    if isinstance(value, Iterable):
        items = list(value)
        return b"*" + str(len(items)).encode() + CRLF + b"".join(encode(i) for i in items)
    raise TypeError(f"cannot encode {type(value).__name__}")


def encode_command(args: Iterable[bytes | str | int]) -> bytes:
    """Encode a command as a RESP array of bulk strings (used for the AOF)."""
    parts = [a if isinstance(a, bytes) else str(a).encode() for a in args]
    return b"*" + str(len(parts)).encode() + CRLF + b"".join(
        b"$" + str(len(p)).encode() + CRLF + p + CRLF for p in parts
    )
