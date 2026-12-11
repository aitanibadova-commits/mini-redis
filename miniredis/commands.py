"""Command implementations.

Every command is registered with its arity (like Redis: a positive number means
exactly N arguments including the name, a negative one means at least N) and
whether it writes, which decides if it goes to the append-only file.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass

from .protocol import OK, PONG, Error, SimpleString
from .store import Store, now_ms


@dataclass(frozen=True)
class Command:
    name: str
    handler: Callable
    arity: int
    write: bool = False


COMMANDS: dict[bytes, Command] = {}


def command(name: str, arity: int, write: bool = False):
    def register(fn):
        COMMANDS[name.encode()] = Command(name, fn, arity, write)
        return fn
    return register


def check_arity(cmd: Command, argc: int) -> None:
    if (cmd.arity > 0 and argc != cmd.arity) or (cmd.arity < 0 and argc < -cmd.arity):
        raise Error(f"wrong number of arguments for '{cmd.name.lower()}' command")


def to_int(raw: bytes) -> int:
    try:
        return int(raw)
    except ValueError:
        raise Error("value is not an integer or out of range") from None


def to_float(raw: bytes) -> float:
    try:
        return float(raw)
    except ValueError:
        raise Error("value is not a valid float") from None


SYNTAX = Error("syntax error")

# --- connection / server ------------------------------------------------------

@command("PING", -1)
def ping(db: Store, *args):
    return args[0] if args else PONG


@command("ECHO", 2)
def echo(db: Store, msg):
    return msg


@command("DBSIZE", 1)
def dbsize(db: Store):
    return len(db)


@command("FLUSHALL", -1, write=True)
def flushall(db: Store, *_):
    db.flush()
    return OK


@command("FLUSHDB", -1, write=True)
def flushdb(db: Store, *_):
    db.flush()
    return OK


# --- keys -------------------------------------------------------------------

@command("DEL", -2, write=True)
def delete(db: Store, *keys):
    return sum(db.delete(k) for k in keys if db.exists(k))


@command("EXISTS", -2)
def exists(db: Store, *keys):
    return sum(db.exists(k) for k in keys)


@command("TYPE", 2)
def type_(db: Store, key):
    return SimpleString(db.type_of(key))


@command("KEYS", 2)
def keys(db: Store, pattern):
    return db.keys(pattern)


@command("RENAME", 3, write=True)
def rename(db: Store, src, dst):
    value = db.get(src)
    if value is None:
        raise Error("no such key")
    deadline = db.expires.get(src)
    db.delete(src)
    db.set(dst, value)
    if deadline:
        db.expires[dst] = deadline
    return OK


@command("EXPIRE", 3, write=True)
def expire(db: Store, key, seconds):
    return int(db.expire_at(key, now_ms() + to_int(seconds) * 1000))


@command("PEXPIRE", 3, write=True)
def pexpire(db: Store, key, ms):
    return int(db.expire_at(key, now_ms() + to_int(ms)))


@command("PEXPIREAT", 3, write=True)
def pexpireat(db: Store, key, when):
    return int(db.expire_at(key, to_int(when)))


@command("TTL", 2)
def ttl(db: Store, key):
    t = db.ttl_ms(key)
    return t if t < 0 else (t + 999) // 1000


@command("PTTL", 2)
def pttl(db: Store, key):
    return db.ttl_ms(key)


@command("PERSIST", 2, write=True)
def persist(db: Store, key):
    return int(db.persist(key))


# --- strings ----------------------------------------------------------------

@command("GET", 2)
def get(db: Store, key):
    return db.get(key, bytes)


@command("SET", -3, write=True)
def set_(db: Store, key, value, *opts):
    expire_ms = None
    nx = xx = keep_ttl = return_old = False
    it = iter(opts)
    for opt in it:
        o = opt.upper()
        if o in (b"EX", b"PX"):
            amount = to_int(next(it, b"x"))
            if amount <= 0:
                raise Error("invalid expire time in 'set' command")
            expire_ms = now_ms() + (amount * 1000 if o == b"EX" else amount)
        elif o == b"NX":
            nx = True
        elif o == b"XX":
            xx = True
        elif o == b"KEEPTTL":
            keep_ttl = True
        elif o == b"GET":
            return_old = True
        else:
            raise SYNTAX
    if nx and xx:
        raise SYNTAX

    old = db.get(key, bytes) if return_old else None
    present = db.exists(key)
    if (nx and present) or (xx and not present):
        return old if return_old else None
    db.set(key, value, keep_ttl=keep_ttl)
    if expire_ms is not None:
        db.expires[key] = expire_ms
    return old if return_old else OK


@command("SETNX", 3, write=True)
def setnx(db: Store, key, value):
    if db.exists(key):
        return 0
    db.set(key, value)
    return 1


@command("MSET", -3, write=True)
def mset(db: Store, *pairs):
    if len(pairs) % 2:
        raise Error("wrong number of arguments for 'mset' command")
    for k, v in zip(pairs[::2], pairs[1::2]):
        db.set(k, v)
    return OK


@command("MGET", -2)
def mget(db: Store, *keys):
    out = []
    for k in keys:
        v = db.get(k)
        out.append(v if isinstance(v, bytes) else None)
    return out


@command("APPEND", 3, write=True)
def append(db: Store, key, value):
    new = (db.get(key, bytes) or b"") + value
    db.set(key, new, keep_ttl=True)
    return len(new)


@command("STRLEN", 2)
def strlen(db: Store, key):
    return len(db.get(key, bytes) or b"")


def _incr(db: Store, key: bytes, by: int) -> int:
    current = db.get(key, bytes)
    n = to_int(current) if current is not None else 0
    n += by
    if not -(2**63) <= n < 2**63:
        raise Error("increment or decrement would overflow")
    db.set(key, str(n).encode(), keep_ttl=True)
    return n


@command("INCR", 2, write=True)
def incr(db: Store, key):
    return _incr(db, key, 1)


@command("DECR", 2, write=True)
def decr(db: Store, key):
    return _incr(db, key, -1)


@command("INCRBY", 3, write=True)
def incrby(db: Store, key, by):
    return _incr(db, key, to_int(by))


@command("DECRBY", 3, write=True)
def decrby(db: Store, key, by):
    return _incr(db, key, -to_int(by))


@command("INCRBYFLOAT", 3, write=True)
def incrbyfloat(db: Store, key, by):
    current = db.get(key, bytes)
    n = (to_float(current) if current is not None else 0.0) + to_float(by)
    text = repr(n).removesuffix(".0").encode() if n == int(n) else repr(n).encode()
    db.set(key, text, keep_ttl=True)
    return text


# --- lists ------------------------------------------------------------------

@command("LPUSH", -3, write=True)
def lpush(db: Store, key, *values):
    lst = db.get_or_create(key, deque)
    lst.extendleft(values)
    return len(lst)


@command("RPUSH", -3, write=True)
def rpush(db: Store, key, *values):
    lst = db.get_or_create(key, deque)
    lst.extend(values)
    return len(lst)


def _pop(db: Store, key: bytes, count: bytes | None, left: bool):
    lst = db.get(key, deque)
    if lst is None:
        return None
    take = lst.popleft if left else lst.pop
    if count is None:
        value = take()
        db.drop_if_empty(key)
        return value
    n = to_int(count)
    if n < 0:
        raise Error("value is out of range, must be positive")
    out = [take() for _ in range(min(n, len(lst)))]
    db.drop_if_empty(key)
    return out


@command("LPOP", -2, write=True)
def lpop(db: Store, key, count=None):
    return _pop(db, key, count, left=True)


@command("RPOP", -2, write=True)
def rpop(db: Store, key, count=None):
    return _pop(db, key, count, left=False)


@command("LLEN", 2)
def llen(db: Store, key):
    lst = db.get(key, deque)
    return len(lst) if lst else 0


def _norm_range(start: int, stop: int, length: int) -> tuple[int, int]:
    if start < 0:
        start = max(length + start, 0)
    if stop < 0:
        stop = length + stop
    return start, min(stop, length - 1)


@command("LRANGE", 4)
def lrange(db: Store, key, start, stop):
    lst = db.get(key, deque)
    if not lst:
        return []
    a, b = _norm_range(to_int(start), to_int(stop), len(lst))
    if a > b:
        return []
    return list(lst)[a:b + 1]


@command("LINDEX", 3)
def lindex(db: Store, key, index):
    lst = db.get(key, deque)
    if not lst:
        return None
    i = to_int(index)
    try:
        return lst[i]
    except IndexError:
        return None


@command("LTRIM", 4, write=True)
def ltrim(db: Store, key, start, stop):
    lst = db.get(key, deque)
    if lst is None:
        return OK
    a, b = _norm_range(to_int(start), to_int(stop), len(lst))
    kept = list(lst)[a:b + 1] if a <= b else []
    lst.clear()
    lst.extend(kept)
    db.drop_if_empty(key)
    return OK


# --- hashes -----------------------------------------------------------------

@command("HSET", -4, write=True)
def hset(db: Store, key, *pairs):
    if len(pairs) % 2:
        raise Error("wrong number of arguments for 'hset' command")
    h = db.get_or_create(key, dict)
    added = 0
    for f, v in zip(pairs[::2], pairs[1::2]):
        added += f not in h
        h[f] = v
    return added


@command("HGET", 3)
def hget(db: Store, key, field):
    h = db.get(key, dict)
    return h.get(field) if h else None


@command("HMGET", -3)
def hmget(db: Store, key, *fields):
    h = db.get(key, dict) or {}
    return [h.get(f) for f in fields]


@command("HDEL", -3, write=True)
def hdel(db: Store, key, *fields):
    h = db.get(key, dict)
    if not h:
        return 0
    removed = sum(h.pop(f, None) is not None for f in fields)
    db.drop_if_empty(key)
    return removed


@command("HGETALL", 2)
def hgetall(db: Store, key):
    h = db.get(key, dict) or {}
    return [x for pair in h.items() for x in pair]


@command("HKEYS", 2)
def hkeys(db: Store, key):
    return list(db.get(key, dict) or {})


@command("HVALS", 2)
def hvals(db: Store, key):
    return list((db.get(key, dict) or {}).values())


@command("HLEN", 2)
def hlen(db: Store, key):
    return len(db.get(key, dict) or {})


@command("HEXISTS", 3)
def hexists(db: Store, key, field):
    return int(field in (db.get(key, dict) or {}))


@command("HINCRBY", 4, write=True)
def hincrby(db: Store, key, field, by):
    h = db.get_or_create(key, dict)
    n = to_int(h.get(field, b"0")) + to_int(by)
    h[field] = str(n).encode()
    return n


# --- sets -------------------------------------------------------------------

@command("SADD", -3, write=True)
def sadd(db: Store, key, *members):
    s = db.get_or_create(key, set)
    before = len(s)
    s.update(members)
    return len(s) - before


@command("SREM", -3, write=True)
def srem(db: Store, key, *members):
    s = db.get(key, set)
    if not s:
        return 0
    before = len(s)
    s.difference_update(members)
    removed = before - len(s)
    db.drop_if_empty(key)
    return removed


@command("SMEMBERS", 2)
def smembers(db: Store, key):
    return sorted(db.get(key, set) or ())


@command("SISMEMBER", 3)
def sismember(db: Store, key, member):
    return int(member in (db.get(key, set) or ()))


@command("SCARD", 2)
def scard(db: Store, key):
    return len(db.get(key, set) or ())


@command("SINTER", -2)
def sinter(db: Store, *keys):
    sets = [db.get(k, set) or set() for k in keys]
    return sorted(set.intersection(*sets))


@command("SUNION", -2)
def sunion(db: Store, *keys):
    return sorted(set().union(*(db.get(k, set) or set() for k in keys)))
