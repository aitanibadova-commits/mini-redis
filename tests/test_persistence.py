import time

import pytest
import redis

from conftest import RunningServer


def test_aof_survives_restart(tmp_path):
    aof = tmp_path / "appendonly.aof"
    with RunningServer(aof_path=str(aof), fsync="always") as s:
        r = s.client()
        r.set("name", "maga")
        r.rpush("queue", "a", "b")
        r.hset("h", mapping={"x": "1"})
        r.sadd("tags", "py", "go")
        r.incr("counter")
        r.incr("counter")
        r.delete("tags")

    with RunningServer(aof_path=str(aof)) as s:
        r = s.client()
        assert r.get("name") == b"maga"
        assert r.lrange("queue", 0, -1) == [b"a", b"b"]
        assert r.hgetall("h") == {b"x": b"1"}
        assert r.get("counter") == b"2"
        assert r.exists("tags") == 0


def test_relative_ttl_is_stored_as_absolute(tmp_path):
    aof = tmp_path / "a.aof"
    with RunningServer(aof_path=str(aof), fsync="always") as s:
        r = s.client()
        r.set("short", "x", px=200)
        r.set("long", "y", ex=1000)
    assert b"PEXPIREAT" in aof.read_bytes()
    time.sleep(0.3)
    with RunningServer(aof_path=str(aof)) as s:
        r = s.client()
        assert r.get("short") is None  # expired while the server was down
        assert r.ttl("long") > 990


def test_rewrite_compacts_file(tmp_path):
    aof = tmp_path / "a.aof"
    with RunningServer(aof_path=str(aof), fsync="always") as s:
        r = s.client()
        for _ in range(500):
            r.incr("n")
        before = aof.stat().st_size
        r.execute_command("BGREWRITEAOF")
        after = aof.stat().st_size
        r.incr("n")  # still appending after the rewrite
    assert after < before / 50
    with RunningServer(aof_path=str(aof)) as s:
        assert s.client().get("n") == b"501"


def test_password(tmp_path):
    with RunningServer(password="s3cret") as s:
        with pytest.raises(redis.AuthenticationError):
            s.client().ping()
        with pytest.raises(redis.AuthenticationError):
            s.client(password="wrong").ping()
        assert s.client(password="s3cret").ping()
