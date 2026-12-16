"""API key lookup. Keys are stored as SHA-256 hashes, so a database leak does not leak keys."""

import hashlib
from dataclasses import dataclass

import asyncpg


class KeyStoreUnavailable(Exception):
    """The key database could not be reached."""


@dataclass(frozen=True)
class ApiKey:
    id: int
    name: str
    requests_per_minute: int
    tokens_per_minute: int


def hash_key(raw_key: str) -> str:
    # A fast hash is fine here: our keys are long random strings, not human passwords.
    return hashlib.sha256(raw_key.encode()).hexdigest()


class PostgresKeyStore:
    def __init__(self, pool: asyncpg.Pool):
        self._pool = pool

    async def lookup(self, raw_key: str) -> ApiKey | None:
        try:
            row = await self._pool.fetchrow(
                "SELECT id, name, requests_per_minute, tokens_per_minute FROM api_keys "
                "WHERE key_hash = $1 AND revoked_at IS NULL",
                hash_key(raw_key),
            )
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as exc:
            raise KeyStoreUnavailable(str(exc)) from exc
        if row is None:
            return None
        return ApiKey(
            id=row["id"],
            name=row["name"],
            requests_per_minute=row["requests_per_minute"],
            tokens_per_minute=row["tokens_per_minute"],
        )
