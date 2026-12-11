import argparse
import asyncio
import logging
import os

from . import __version__
from .server import Server


def main() -> None:
    p = argparse.ArgumentParser(prog="miniredis", description="Redis-compatible in-memory database")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=6379)
    p.add_argument("--aof", metavar="FILE", help="enable append-only persistence to FILE")
    p.add_argument("--appendfsync", choices=["always", "everysec", "no"], default="everysec")
    p.add_argument("--requirepass", default=os.environ.get("MINIREDIS_PASSWORD"))
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    args = p.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s * %(message)s", datefmt="%d %b %H:%M:%S")
    server = Server(args.host, args.port, args.aof, args.appendfsync, args.requirepass)
    try:
        asyncio.run(server.serve_forever())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
