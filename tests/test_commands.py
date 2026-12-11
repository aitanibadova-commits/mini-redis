"""Integration tests through the official redis-py client."""

import threading
import time

import pytest
import redis


def test_ping_echo(r):
    assert r.ping() is True
    assert r.echo("hi") == b"hi"


def test_strings(r):
    assert r.set("name", "maga")
    assert r.get("name") == b"maga"
    assert r.get("missing") is None
    assert r.append("name", "!") == 5
    assert r.strlen("name") == 5
    assert r.mset({"a": 1, "b": 2})
    assert r.mget("a", "b", "nope") == [b"1", b"2", None]


def test_set_options(r):
    assert r.set("k", "1", nx=True)
    assert r.set("k", "2", nx=True) is None
    assert r.set("other", "x", xx=True) is None
    assert r.set("k", "3", xx=True)
    assert r.set("k", "4", get=True) == b"3"
    with pytest.raises(redis.ResponseError, match="syntax error"):
        r.execute_command("SET", "k", "v", "NX", "XX")


def test_counters(r):
    assert r.incr("c") == 1
    assert r.incrby("c", 10) == 11
    assert r.decr("c") == 10
    assert r.incrbyfloat("f", 1.5) == 1.5
    r.set("s", "abc")
    with pytest.raises(redis.ResponseError, match="not an integer"):
        r.incr("s")


def test_expiry(r):
    r.set("tmp", "x", px=150)
    assert 0 < r.pttl("tmp") <= 150
    assert r.ttl("plain") == -2
    r.set("plain", "y")
    assert r.ttl("plain") == -1
    time.sleep(0.2)
    assert r.get("tmp") is None
    assert r.exists("tmp") == 0


def test_expire_persist(r):
    r.set("k", "v")
    assert r.expire("k", 100)
    assert 99 <= r.ttl("k") <= 100
    assert r.persist("k")
    assert r.ttl("k") == -1
    assert r.expire("ghost", 10) is False


def test_active_expiry_removes_untouched_keys(server, r):
    for i in range(200):
        r.set(f"k{i}", "v", px=50)
    time.sleep(0.6)  # never read them again: the background cycle must clean up
    assert server.server.db.expired_keys > 0
    assert r.dbsize() < 200


def test_set_clears_ttl_unless_keepttl(r):
    r.set("k", "v", ex=100)
    r.set("k", "v2")
    assert r.ttl("k") == -1
    r.set("k", "v3", ex=100)
    r.set("k", "v4", keepttl=True)
    assert r.ttl("k") > 0


def test_lists(r):
    assert r.rpush("l", "a", "b", "c") == 3
    assert r.lpush("l", "z") == 4
    assert r.lrange("l", 0, -1) == [b"z", b"a", b"b", b"c"]
    assert r.lrange("l", -2, -1) == [b"b", b"c"]
    assert r.lrange("l", 5, 10) == []
    assert r.lindex("l", -1) == b"c"
    assert r.lpop("l") == b"z"
    assert r.rpop("l", 2) == [b"c", b"b"]
    assert r.llen("l") == 1
    r.rpop("l")
    assert r.exists("l") == 0  # empty containers disappear


def test_ltrim(r):
    r.rpush("l", *range(10))
    r.ltrim("l", 2, 4)
    assert r.lrange("l", 0, -1) == [b"2", b"3", b"4"]


def test_hashes(r):
    assert r.hset("user:1", mapping={"name": "Maga", "lang": "python"}) == 2
    assert r.hset("user:1", "lang", "go") == 0
    assert r.hget("user:1", "lang") == b"go"
    assert r.hgetall("user:1") == {b"name": b"Maga", b"lang": b"go"}
    assert r.hincrby("user:1", "visits", 3) == 3
    assert r.hlen("user:1") == 3
    assert r.hexists("user:1", "name")
    assert r.hdel("user:1", "name", "nope") == 1
    assert sorted(r.hkeys("user:1")) == [b"lang", b"visits"]


def test_sets(r):
    assert r.sadd("s1", "a", "b", "c") == 3
    assert r.sadd("s1", "a") == 0
    r.sadd("s2", "b", "c", "d")
    assert r.sinter("s1", "s2") == {b"b", b"c"}
    assert r.sunion("s1", "s2") == {b"a", b"b", b"c", b"d"}
    assert r.sismember("s1", "a")
    assert r.srem("s1", "a", "zzz") == 1
    assert r.scard("s1") == 2


def test_wrongtype(r):
    r.set("str", "x")
    with pytest.raises(redis.ResponseError, match="WRONGTYPE"):
        r.lpush("str", "y")
    assert r.type("str") == b"string"
    r.rpush("lst", "a")
    assert r.type("lst") == b"list"


def test_keys_rename_del(r):
    r.mset({"user:1": 1, "user:2": 2, "post:1": 3})
    assert sorted(r.keys("user:*")) == [b"user:1", b"user:2"]
    r.rename("post:1", "post:9")
    assert r.get("post:9") == b"3"
    assert r.delete("user:1", "user:2", "nope") == 2
    assert r.dbsize() == 1
    r.flushall()
    assert r.dbsize() == 0


def test_unknown_command_and_arity(r):
    with pytest.raises(redis.ResponseError, match="unknown command"):
        r.execute_command("NOPE")
    with pytest.raises(redis.ResponseError, match="wrong number of arguments"):
        r.execute_command("GET")


def test_pipeline(r):
    pipe = r.pipeline(transaction=False)
    for i in range(100):
        pipe.incr("n")
    assert pipe.execute()[-1] == 100


def test_transaction(r):
    pipe = r.pipeline(transaction=True)
    pipe.set("a", 1).incr("a").get("a")
    assert pipe.execute() == [True, 2, b"2"]


def test_transaction_aborts_on_queue_error(server):
    import socket

    with socket.create_connection(("127.0.0.1", server.server.port)) as sock:
        sock.sendall(b"MULTI\r\nSET x 1\r\nGET\r\nEXEC\r\n")
        reply = b""
        while reply.count(b"\r\n") < 4:
            reply += sock.recv(4096)
    assert reply.startswith(b"+OK\r\n+QUEUED\r\n-ERR wrong number")
    assert b"-EXECABORT" in reply
    assert server.client().get("x") is None


def test_pubsub(server):
    sub_client, pub_client = server.client(), server.client()
    p = sub_client.pubsub()
    p.subscribe("news")
    p.psubscribe("logs.*")
    for _ in range(2):  # subscription confirmations
        assert p.get_message(timeout=1)["type"] in ("subscribe", "psubscribe")

    assert pub_client.publish("news", "hello") == 1
    assert pub_client.publish("logs.error", "disk full") == 1
    assert pub_client.publish("nobody", "x") == 0

    msg = p.get_message(timeout=1)
    assert (msg["type"], msg["channel"], msg["data"]) == ("message", b"news", b"hello")
    msg = p.get_message(timeout=1)
    assert (msg["type"], msg["pattern"], msg["data"]) == ("pmessage", b"logs.*", b"disk full")
    p.close()


def test_many_concurrent_clients(server):
    def work(i):
        c = server.client()
        for _ in range(50):
            c.incr("shared")
        c.close()

    threads = [threading.Thread(target=work, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert server.client().get("shared") == b"1000"  # every INCR is atomic


def test_info(r):
    info = r.info()
    assert "redis_version" in info
    assert info["connected_clients"] >= 1
