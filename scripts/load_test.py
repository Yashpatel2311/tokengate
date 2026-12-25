"""Load test: many users sending streaming requests at the same time, for a fixed time.

Each "user" sends one streaming request, waits for the whole answer, then sends the
next one, until the time is up. For every request we record:
  - status (200, 429, 502, ... or conn_error if the connection itself failed)
  - TTFT: time until the first `data:` line arrived (what a user feels as "it started")
  - total time until the stream finished
  - whether the stream really ended with `data: [DONE]` (a cut stream is a failure)
  - which gateway instance answered (x-tokengate-instance)

Usage (stack running with `docker compose up -d`):
  TOKENGATE_API_KEY=tg_... python scripts/load_test.py --users 20 --seconds 30

Fault run: start the test, then in another tab stop something (a gateway, Redis,
Postgres) and watch the per-5-second timeline at the end.
"""

import argparse
import asyncio
import json
import os
import time
from collections import Counter

import httpx


def pct(values: list[float], p: float) -> float | None:
    """p-th percentile (0-100) of a list, or None if empty."""
    if not values:
        return None
    s = sorted(values)
    return s[min(len(s) - 1, round(p / 100 * (len(s) - 1)))]


def ms(v: float | None) -> str:
    return "-" if v is None else f"{v * 1000:.0f} ms"


async def user(client: httpx.AsyncClient, url: str, key: str, body: dict, start: float,
               deadline: float, results: list) -> None:
    while time.monotonic() < deadline:
        t0 = time.monotonic()
        rec = {"t": round(t0 - start, 3), "status": None, "instance": "?", "ttft": None,
               "total": None, "complete": False}
        try:
            async with client.stream("POST", url, json=body,
                                     headers={"Authorization": f"Bearer {key}"}) as r:
                rec["status"] = r.status_code
                rec["instance"] = r.headers.get("x-tokengate-instance", "?")
                async for line in r.aiter_lines():
                    if line.startswith("data:") and rec["ttft"] is None:
                        rec["ttft"] = time.monotonic() - t0
                    if line.strip() == "data: [DONE]":
                        rec["complete"] = True
        except httpx.HTTPError as e:
            rec["status"] = "conn_error"
            rec["error"] = type(e).__name__
        rec["total"] = time.monotonic() - t0
        results.append(rec)
        if rec["status"] != 200:
            await asyncio.sleep(0.05)  # don't spin when every request fails instantly


def outcome(rec: dict) -> str:
    if rec["status"] == 200:
        return "ok" if rec["complete"] else "cut_stream"
    return str(rec["status"])


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8080/v1/chat/completions")
    parser.add_argument("--users", type=int, default=20, help="requests in flight at the same time")
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--model", default="chat-demo")
    parser.add_argument("--max-tokens", type=int, default=20)
    parser.add_argument("--cache", action="store_true", help="temperature 0: repeats become cache hits")
    parser.add_argument("--out", help="also save every request as JSON lines to this file")
    args = parser.parse_args()

    key = os.environ.get("TOKENGATE_API_KEY")
    if not key:
        raise SystemExit("Set TOKENGATE_API_KEY first (make a key with a high limit, see the README)")

    body = {"model": args.model, "messages": [{"role": "user", "content": "Say hi"}],
            "max_tokens": args.max_tokens, "stream": True}
    if args.cache:
        body["temperature"] = 0

    results: list = []
    limits = httpx.Limits(max_connections=args.users, max_keepalive_connections=args.users)
    async with httpx.AsyncClient(timeout=httpx.Timeout(30.0), limits=limits) as client:
        start = time.monotonic()
        deadline = start + args.seconds
        print(f"{args.users} users for {args.seconds} s → {args.url} (model {args.model}) ...")
        await asyncio.gather(*[user(client, args.url, key, body, start, deadline, results)
                               for _ in range(args.users)])
        elapsed = time.monotonic() - start

    ok = [r for r in results if outcome(r) == "ok"]
    counts = Counter(outcome(r) for r in results)
    instances = Counter(r["instance"] for r in ok)

    print(f"\nRequests: {len(results)} in {elapsed:.1f} s  →  {len(results) / elapsed:.1f} req/s "
          f"({len(ok) / elapsed:.1f} successful req/s)")
    print("Results:  " + "  ".join(f"{k}: {v}" for k, v in sorted(counts.items())))
    print("Answered by instance:  " + "  ".join(f"{k}: {v}" for k, v in sorted(instances.items())))
    ttft = [r["ttft"] for r in ok if r["ttft"] is not None]
    total = [r["total"] for r in ok]
    print(f"TTFT   p50 {ms(pct(ttft, 50))}   p95 {ms(pct(ttft, 95))}   p99 {ms(pct(ttft, 99))}")
    print(f"Total  p50 {ms(pct(total, 50))}   p95 {ms(pct(total, 95))}   p99 {ms(pct(total, 99))}")
    errors = len(results) - len(ok)
    print(f"Error rate: {errors / max(1, len(results)) * 100:.2f}%")

    print("\nTimeline (5-second buckets, by when the request started):")
    buckets: dict[int, Counter] = {}
    for r in results:
        buckets.setdefault(int(r["t"] // 5), Counter())[outcome(r)] += 1
    for b in sorted(buckets):
        c = buckets[b]
        rest = "  ".join(f"{k}: {v}" for k, v in sorted(c.items()) if k != "ok")
        print(f"  {b * 5:>3}-{b * 5 + 5:<3} s   ok: {c.get('ok', 0):<5} {rest}")

    if args.out:
        with open(args.out, "w") as f:
            for r in results:
                f.write(json.dumps(r) + "\n")
        print(f"\nSaved {len(results)} requests to {args.out}")


if __name__ == "__main__":
    asyncio.run(main())
