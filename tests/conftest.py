import asyncio
import threading

import pytest
import redis

from miniredis.server import Server


class RunningServer:
    """Runs a Server on its own event loop in a background thread."""

    def __init__(self, **kwargs):
        self.server = Server(port=0, **kwargs)
        self.loop = asyncio.new_event_loop()
        self._ready = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_until_complete(self.server.start())
        self._ready.set()
        self.loop.run_forever()

    def __enter__(self):
        self.thread.start()
        assert self._ready.wait(5), "server did not start"
        return self

    def __exit__(self, *exc):
        asyncio.run_coroutine_threadsafe(self.server.stop(), self.loop).result(5)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(5)

    def client(self, **kwargs) -> redis.Redis:
        kwargs.setdefault("protocol", 2)  # mini-redis speaks RESP2
        return redis.Redis(host="127.0.0.1", port=self.server.port, **kwargs)


@pytest.fixture
def server():
    with RunningServer() as s:
        yield s


@pytest.fixture
def r(server):
    client = server.client()
    yield client
    client.close()
