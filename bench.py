"""Tiny benchmark: SET/GET throughput, with and without pipelining.

    python -m miniredis --port 6390 &
    python bench.py --port 6390
"""

from __future__ import annotations

import argparse
import time

import redis


def run(r: redis.Redis, n: int, pipeline: int) -> dict[str, float]:
    results = {}
    for op in ("SET", "GET"):
        start = time.perf_counter()
        if pipeline <= 1:
            for i in range(n):
                r.set(f"key:{i}", "value") if op == "SET" else r.get(f"key:{i}")
        else:
            for chunk in range(0, n, pipeline):
                p = r.pipeline(transaction=False)
                for i in range(chunk, min(chunk + pipeline, n)):
                    p.set(f"key:{i}", "value") if op == "SET" else p.get(f"key:{i}")
                p.execute()
        results[op] = n / (time.perf_counter() - start)
    return results


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=6379)
    ap.add_argument("-n", type=int, default=50_000)
    args = ap.parse_args()

    r = redis.Redis(host=args.host, port=args.port, protocol=2)
    r.flushall()
    print(f"{'mode':<16}{'SET ops/s':>12}{'GET ops/s':>12}")
    for pipe in (1, 16, 128):
        res = run(r, args.n if pipe > 1 else args.n // 5, pipe)
        label = "no pipeline" if pipe == 1 else f"pipeline {pipe}"
        print(f"{label:<16}{res['SET']:>12,.0f}{res['GET']:>12,.0f}")


if __name__ == "__main__":
    main()
