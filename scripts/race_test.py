"""Fire many requests at the same moment, split across gateway instances, and count results.

Proves the rate limit holds across instances (shared Redis + atomic Lua).

Usage:
  TOKENGATE_API_KEY=tg_... python scripts/race_test.py --n 20 --ports 8080,8081
  TOKENGATE_API_KEY=tg_... python scripts/race_test.py --n 20 --ports 8080   (through nginx)

Results are grouped by the instance that answered (x-tokengate-instance header).
"""

import argparse
import asyncio
import os
from collections import Counter

import httpx


async def one(client: httpx.AsyncClient, port: int, key: str) -> tuple[str, int]:
    r = await client.post(
        f"http://localhost:{port}/v1/chat/completions",
        json={"model": "chat-demo", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 1},
        headers={"Authorization": f"Bearer {key}"},
    )
    return f"{port}/{r.headers.get('x-tokengate-instance', '?')}", r.status_code


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=20)
    parser.add_argument("--ports", default="8080,8081")
    args = parser.parse_args()

    key = os.environ.get("TOKENGATE_API_KEY")
    if not key:
        raise SystemExit("Set TOKENGATE_API_KEY first (create one with scripts/create_key.py)")
    ports = [int(p) for p in args.ports.split(",")]

    async with httpx.AsyncClient(timeout=30) as client:
        results = await asyncio.gather(*[one(client, ports[i % len(ports)], key) for i in range(args.n)])

    print(f"Sent {args.n} requests at once across ports {ports}")
    for (where, status), count in sorted(Counter(results).items()):
        port, instance = where.split("/")
        print(f"  port {port}  instance {instance}  status {status}: {count}")
    totals = Counter(status for _, status in results)
    print(f"TOTAL  200 OK: {totals.get(200, 0)}   429 rate limited: {totals.get(429, 0)}   other: "
          f"{sum(c for s, c in totals.items() if s not in (200, 429))}")


if __name__ == "__main__":
    asyncio.run(main())
