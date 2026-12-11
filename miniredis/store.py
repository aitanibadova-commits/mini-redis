"""The keyspace: values, types and expiration.

Expiration works like in Redis, in two ways:

* lazily — every read checks the key's deadline first;
* actively — `active_expire_cycle()` samples keys that have a TTL and deletes the
  expired ones; if more than 25% of the sample was expired it samples again.
"""

from __future__ import annotations

import fnmatch
import random
import time
from collections import deque

from .protocol import Error

WRONGTYPE = Error("Operation against a key holding the wrong kind of value", "WRONGTYPE")


def now_ms() -> int:
    return int(time.time() * 1000)


class Store:
    SAMPLE = 20

    def __init__(self) -> None:
        self.data: dict[bytes, object] = {}
        self.expires: dict[bytes, int] = {}  # key -> unix time in ms
        self.expired_keys = 0

    # --- low level -------------------------------------------------------
    def _alive(self, key: bytes) -> bool:
        deadline = self.expires.get(key)
        if deadline is not None and deadline <= now_ms():
            self.delete(key)
            self.expired_keys += 1
            return False
        return key in self.data

    def get(self, key: bytes, kind: type | None = None):
        if not self._alive(key):
            return None
        value = self.data[key]
        if kind is not None and not isinstance(value, kind):
            raise WRONGTYPE
        return value

    def get_or_create(self, key: bytes, kind: type):
        value = self.get(key, kind)
        if value is None:
            value = kind()
            self.data[key] = value
        return value

    def set(self, key: bytes, value, keep_ttl: bool = False) -> None:
        self.data[key] = value
        if not keep_ttl:
            self.expires.pop(key, None)

    def delete(self, key: bytes) -> bool:
        self.expires.pop(key, None)
        return self.data.pop(key, None) is not None

    def drop_if_empty(self, key: bytes) -> None:
        """Redis never keeps empty lists/hashes/sets around."""
        value = self.data.get(key)
        if value is not None and not isinstance(value, bytes) and len(value) == 0:
            self.delete(key)

    def exists(self, key: bytes) -> bool:
        return self._alive(key)

    def type_of(self, key: bytes) -> str:
        value = self.get(key)
        return {bytes: "string", deque: "list", dict: "hash", set: "set"}.get(type(value), "none")

    # --- expiration ------------------------------------------------------
    def expire_at(self, key: bytes, when_ms: int) -> bool:
        if not self._alive(key):
            return False
        if when_ms <= now_ms():
            self.delete(key)
        else:
            self.expires[key] = when_ms
        return True

    def ttl_ms(self, key: bytes) -> int:
        if not self._alive(key):
            return -2
        deadline = self.expires.get(key)
        return -1 if deadline is None else max(deadline - now_ms(), 0)

    def persist(self, key: bytes) -> bool:
        return self._alive(key) and self.expires.pop(key, None) is not None

    def active_expire_cycle(self, max_rounds: int = 16) -> int:
        removed = 0
        for _ in range(max_rounds):
            if not self.expires:
                break
            sample = random.sample(list(self.expires), min(self.SAMPLE, len(self.expires)))
            t = now_ms()
            hit = [k for k in sample if self.expires[k] <= t]
            for k in hit:
                self.delete(k)
            removed += len(hit)
            if len(hit) <= len(sample) // 4:
                break
        self.expired_keys += removed
        return removed

    # --- whole keyspace ----------------------------------------------------
    def keys(self, pattern: bytes = b"*") -> list[bytes]:
        pat = pattern.decode("latin-1")
        return [k for k in list(self.data) if self._alive(k) and fnmatch.fnmatchcase(k.decode("latin-1"), pat)]

    def flush(self) -> None:
        self.data.clear()
        self.expires.clear()

    def __len__(self) -> int:
        return len(self.data)
