"""Create an API key. The key is printed ONCE; only its hash is stored.

Usage:  python scripts/create_key.py studybot --rpm 60 --tpm 20000
"""

import argparse
import asyncio
import os
import secrets
import sys
from pathlib import Path

import asyncpg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # so "gateway" can be imported
from gateway.auth import hash_key  # noqa: E402

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://tokengate:tokengate_dev_only@localhost:5432/tokengate")


async def main() -> None:
    parser = argparse.ArgumentParser(description="Create a TokenGate API key")
    parser.add_argument("name", help="who the key is for, e.g. studybot")
    parser.add_argument("--rpm", type=int, default=60, help="requests per minute (default 60)")
    parser.add_argument("--tpm", type=int, default=20000, help="tokens per minute (default 20000)")
    args = parser.parse_args()

    raw_key = "tg_" + secrets.token_urlsafe(32)
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        key_id = await conn.fetchval(
            "INSERT INTO api_keys (name, key_hash, key_prefix, requests_per_minute, tokens_per_minute) "
            "VALUES ($1, $2, $3, $4, $5) RETURNING id",
            args.name, hash_key(raw_key), raw_key[:7], args.rpm, args.tpm,
        )
    finally:
        await conn.close()

    print(f"Created key #{key_id} for '{args.name}' ({args.rpm} requests/min, {args.tpm} tokens/min).")
    print("Copy it now. It is NOT stored and cannot be shown again:")
    print(raw_key)


if __name__ == "__main__":
    asyncio.run(main())
