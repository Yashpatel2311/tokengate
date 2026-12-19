"""The usage ledger: one Postgres row per answered request, and spending totals.

Why writes are idempotent: a write can succeed in Postgres while its reply is lost
(network blip, timeout). We then retry the same INSERT. Without ON CONFLICT DO NOTHING
that retry would add a second row and bill the request twice. With it, the second
INSERT finds the same entry_id already there and does nothing.
"""

import uuid
from dataclasses import dataclass
from decimal import Decimal

import anyio
import asyncpg

WRITE_ATTEMPTS = 3
DB_TIMEOUT_S = 2.0

INSERT_SQL = """
INSERT INTO usage_ledger (entry_id, request_id, key_id, provider, model, provider_model,
                          outcome, prompt_tokens, completion_tokens, usage_source, cost_usd)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (entry_id) DO NOTHING
"""

SPENT_SQL = "SELECT COALESCE(SUM(cost_usd), 0) FROM usage_ledger WHERE provider = $1"


class LedgerUnavailable(Exception):
    """Postgres could not be reached (or refused the row)."""


@dataclass(frozen=True)
class UsageRow:
    entry_id: uuid.UUID
    request_id: str
    key_id: int
    provider: str
    model: str
    provider_model: str
    outcome: str
    prompt_tokens: int
    completion_tokens: int
    usage_source: str
    cost_usd: Decimal


class PostgresLedger:
    def __init__(self, pool: asyncpg.Pool):
        self.pool = pool

    async def record(self, row: UsageRow) -> bool:
        """Write one row. True = new row, False = it was already there (a duplicate write)."""
        last_error = None
        for attempt in range(WRITE_ATTEMPTS):
            try:
                status = await self.pool.execute(
                    INSERT_SQL, row.entry_id, row.request_id, row.key_id, row.provider, row.model,
                    row.provider_model, row.outcome, row.prompt_tokens, row.completion_tokens,
                    row.usage_source, row.cost_usd, timeout=DB_TIMEOUT_S,
                )
                return status.endswith(" 1")  # Postgres answers "INSERT 0 1" or "INSERT 0 0"
            except (OSError, TimeoutError, asyncpg.PostgresConnectionError, asyncpg.InterfaceError) as e:
                last_error = e  # temporary: try the SAME row again, ON CONFLICT keeps it safe
                await anyio.sleep(0.1 * (attempt + 1))
            except asyncpg.PostgresError as e:
                raise LedgerUnavailable(f"Postgres refused the row: {e}") from e  # retrying won't help
        raise LedgerUnavailable(f"ledger write failed after {WRITE_ATTEMPTS} attempts: {last_error}")

    async def spent(self, provider: str) -> Decimal:
        """Total recorded cost for one provider, over all time."""
        try:
            return Decimal(await self.pool.fetchval(SPENT_SQL, provider, timeout=DB_TIMEOUT_S))
        except (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError) as e:
            raise LedgerUnavailable(str(e)) from e
