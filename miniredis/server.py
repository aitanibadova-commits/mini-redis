"""asyncio TCP server: one coroutine per client, a single shared keyspace.

All commands run on the event loop thread, so — like real Redis — every
command is atomic without any locks.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict
from dataclasses import dataclass, field
from itertools import count

from . import __version__
from .aof import AOF
from .commands import COMMANDS, check_arity
from .protocol import OK, QUEUED, Error, Parser, ProtocolError, SimpleString, encode
from .store import Store

log = logging.getLogger("miniredis")

class _NoReplyType:
    """Returned by commands that already wrote their own replies (SUBSCRIBE...)."""


_NoReply = _NoReplyType()

PUBSUB_ALLOWED = {b"SUBSCRIBE", b"UNSUBSCRIBE", b"PSUBSCRIBE", b"PUNSUBSCRIBE", b"PING", b"QUIT", b"RESET"}


@dataclass(eq=False)
class Client:
    id: int
    addr: str
    writer: asyncio.StreamWriter
    channels: set[bytes] = field(default_factory=set)
    patterns: set[bytes] = field(default_factory=set)
    multi: list[list[bytes]] | None = None
    multi_error: bool = False
    name: bytes = b""

    @property
    def subscribed(self) -> bool:
        return bool(self.channels or self.patterns)

    def send(self, payload: bytes) -> None:
        if not self.writer.is_closing():
            self.writer.write(payload)


class Server:
    def __init__(self, host: str = "127.0.0.1", port: int = 6379, aof_path: str | None = None,
                 fsync: str = "everysec", password: str | None = None):
        self.host, self.port = host, port
        self.db = Store()
        self.aof = AOF(aof_path, fsync) if aof_path else None
        self.password = password.encode() if password else None
        self.clients: set[Client] = set()
        self.channels: dict[bytes, set[Client]] = defaultdict(set)
        self.patterns: dict[bytes, set[Client]] = defaultdict(set)
        self._ids = count(1)
        self.started = time.time()
        self.total_commands = 0
        self.total_connections = 0
        self._server: asyncio.base_events.Server | None = None
        self._tasks: list[asyncio.Task] = []

    # --- lifecycle -----------------------------------------------------------
    async def start(self) -> None:
        if self.aof:
            n = self.aof.load(self._replay)
            log.info("AOF loaded: %d commands, %d keys", n, len(self.db))
            self.aof.open()
        self._server = await asyncio.start_server(self._handle, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]
        self._tasks.append(asyncio.create_task(self._cron()))
        log.info("mini-redis %s ready on %s:%d", __version__, self.host, self.port)

    async def serve_forever(self) -> None:
        await self.start()
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        if self._server:
            self._server.close()
        # close clients first: wait_closed() waits for every connection handler
        for c in list(self.clients):
            c.writer.close()
        if self._server:
            await self._server.wait_closed()
        if self.aof:
            self.aof.close()

    def _replay(self, args: list[bytes]) -> None:
        cmd = COMMANDS.get(args[0].upper())
        if cmd:
            cmd.handler(self.db, *args[1:])

    async def _cron(self) -> None:
        """Background housekeeping, 10 times per second like Redis' serverCron."""
        while True:
            await asyncio.sleep(0.1)
            self.db.active_expire_cycle()
            if self.aof:
                self.aof.flush()

    # --- connection handling -------------------------------------------------
    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        client = Client(next(self._ids), f"{peer[0]}:{peer[1]}" if peer else "?", writer)
        self.clients.add(client)
        self.total_connections += 1
        authed = self.password is None
        parser = Parser()
        try:
            while data := await reader.read(65536):
                parser.feed(data)
                try:
                    commands = parser.commands()
                except ProtocolError as e:
                    client.send(encode(Error(f"Protocol error: {e}")))
                    break
                for args in commands:
                    name = args[0].upper()
                    if name == b"QUIT":
                        client.send(encode(OK))
                        await writer.drain()
                        return
                    if not authed and name not in (b"AUTH", b"HELLO"):
                        client.send(encode(Error("Authentication required.", "NOAUTH")))
                        continue
                    if name == b"AUTH":
                        authed = self._auth(client, args) or authed
                        continue
                    reply = self.dispatch(client, args)
                    if reply is not _NoReply:
                        client.send(encode(reply))
                await writer.drain()
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            self._unsubscribe_all(client)
            self.clients.discard(client)
            writer.close()

    def _auth(self, client: Client, args: list[bytes]) -> bool:
        if self.password is None:
            client.send(encode(Error("AUTH <password> called without any password configured for the default user.")))
            return False
        if args[-1] == self.password:
            client.send(encode(OK))
            return True
        client.send(encode(Error("invalid username-password pair or user is disabled.", "WRONGPASS")))
        return False

    # --- dispatch --------------------------------------------------------------
    def dispatch(self, client: Client, args: list[bytes]):
        name = args[0].upper()
        self.total_commands += 1

        if client.subscribed and name not in PUBSUB_ALLOWED:
            return Error(f"Can't execute '{name.decode().lower()}': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context")

        special = self._special(client, name, args)
        if special is not NotImplemented:
            return special

        cmd = COMMANDS.get(name)
        if cmd is None:
            if client.multi is not None:
                client.multi_error = True
            shown = " ".join(f"'{a.decode(errors='replace')}'" for a in args[1:4])
            return Error(f"unknown command '{args[0].decode(errors='replace')}', with args beginning with: {shown}")
        try:
            check_arity(cmd, len(args))
        except Error as e:
            if client.multi is not None:
                client.multi_error = True
            return e

        if client.multi is not None:
            client.multi.append(args)
            return QUEUED
        return self._execute(cmd, args)

    def _execute(self, cmd, args):
        try:
            result = cmd.handler(self.db, *args[1:])
        except Error as e:
            return e
        if cmd.write and self.aof:
            self.aof.log(args, self.db)
        return result

    def _special(self, client: Client, name: bytes, args: list[bytes]):
        """Commands that need the server or the client, not just the keyspace."""
        if name == b"MULTI":
            if client.multi is not None:
                return Error("MULTI calls can not be nested")
            client.multi, client.multi_error = [], False
            return OK
        if name == b"EXEC":
            if client.multi is None:
                return Error("EXEC without MULTI")
            queued, failed = client.multi, client.multi_error
            client.multi = None
            if failed:
                return Error("Transaction discarded because of previous errors.", "EXECABORT")
            return [self._execute(COMMANDS[a[0].upper()], a) for a in queued]
        if name == b"DISCARD":
            if client.multi is None:
                return Error("DISCARD without MULTI")
            client.multi = None
            return OK
        if client.multi is not None and name not in COMMANDS:
            return NotImplemented
        if name == b"SUBSCRIBE":
            self._subscribe(client, args[1:], self.channels, client.channels, b"subscribe")
            return _NoReply
        if name == b"PSUBSCRIBE":
            self._subscribe(client, args[1:], self.patterns, client.patterns, b"psubscribe")
            return _NoReply
        if name == b"UNSUBSCRIBE":
            self._unsubscribe(client, args[1:], self.channels, client.channels, b"unsubscribe")
            return _NoReply
        if name == b"PUNSUBSCRIBE":
            self._unsubscribe(client, args[1:], self.patterns, client.patterns, b"punsubscribe")
            return _NoReply
        if name == b"PUBLISH":
            if len(args) != 3:
                return Error("wrong number of arguments for 'publish' command")
            return self.publish(args[1], args[2])
        if name == b"PING" and client.subscribed:
            return [b"pong", args[1] if len(args) > 1 else b""]
        if name == b"INFO":
            return self.info()
        if name == b"BGREWRITEAOF":
            if not self.aof:
                return Error("AOF is disabled")
            self.aof.rewrite(self.db)
            return SimpleString("Background append only file rewriting started")
        if name == b"CLIENT":
            return self._client_cmd(client, args)
        if name == b"HELLO":
            if len(args) > 1 and args[1] != b"2":
                return Error("unsupported protocol version", "NOPROTO")
            return [b"server", b"redis", b"version", f"7.0.0-mini-{__version__}".encode(),
                    b"proto", 2, b"id", client.id, b"mode", b"standalone", b"role", b"master", b"modules", []]
        if name == b"COMMAND":
            return []  # enough for redis-cli to proceed
        if name == b"SELECT":
            return OK if args[1:] == [b"0"] else Error("DB index is out of range")
        if name == b"CONFIG":
            return []
        return NotImplemented

    def _client_cmd(self, client: Client, args: list[bytes]):
        sub = args[1].upper() if len(args) > 1 else b""
        if sub == b"SETNAME" and len(args) == 3:
            client.name = args[2]
            return OK
        if sub == b"GETNAME":
            return client.name or None
        if sub == b"ID":
            return client.id
        if sub == b"LIST":
            return "".join(f"id={c.id} addr={c.addr} name={c.name.decode()} sub={len(c.channels)}\n" for c in self.clients)
        if sub == b"SETINFO":
            return OK
        return Error("unknown subcommand for 'client'")

    # --- pub/sub ---------------------------------------------------------------
    def _subscribe(self, client, names, registry, mine, kind):
        for n in names:
            registry[n].add(client)
            mine.add(n)
            client.send(encode([kind, n, len(client.channels) + len(client.patterns)]))

    def _unsubscribe(self, client, names, registry, mine, kind):
        targets = names or sorted(mine)
        if not targets:
            client.send(encode([kind, None, 0]))
        for n in targets:
            registry.get(n, set()).discard(client)
            if not registry.get(n):
                registry.pop(n, None)
            mine.discard(n)
            client.send(encode([kind, n, len(client.channels) + len(client.patterns)]))

    def _unsubscribe_all(self, client: Client) -> None:
        for n in client.channels:
            self.channels.get(n, set()).discard(client)
        for p in client.patterns:
            self.patterns.get(p, set()).discard(client)

    def publish(self, channel: bytes, message: bytes) -> int:
        import fnmatch

        receivers = 0
        for c in self.channels.get(channel, ()):
            c.send(encode([b"message", channel, message]))
            receivers += 1
        for pattern, subs in self.patterns.items():
            if fnmatch.fnmatchcase(channel.decode("latin-1"), pattern.decode("latin-1")):
                for c in subs:
                    c.send(encode([b"pmessage", pattern, channel, message]))
                    receivers += 1
        return receivers

    # --- INFO --------------------------------------------------------------------
    def info(self) -> bytes:
        uptime = int(time.time() - self.started)
        sections = {
            "Server": {"redis_version": f"7.0.0-mini-{__version__}", "uptime_in_seconds": uptime, "tcp_port": self.port},
            "Clients": {"connected_clients": len(self.clients)},
            "Stats": {"total_connections_received": self.total_connections,
                      "total_commands_processed": self.total_commands,
                      "expired_keys": self.db.expired_keys},
            "Persistence": {"aof_enabled": int(self.aof is not None)},
            "Keyspace": {"db0": f"keys={len(self.db)},expires={len(self.db.expires)}"},
        }
        lines = []
        for title, values in sections.items():
            lines.append(f"# {title}")
            lines += [f"{k}:{v}" for k, v in values.items()]
            lines.append("")
        return "\r\n".join(lines).encode()
