"""Shared test constants and small fakes (imported by conftest.py and the test files)."""

from decimal import Decimal

from gateway.auth import ApiKey, KeyStoreUnavailable
from gateway.cache import CacheUnavailable
from gateway.ledger import LedgerUnavailable
from gateway.ratelimit import Decision, LimiterUnavailable

URL = "/v1/chat/completions"
MSG = [{"role": "user", "content": "hi"}]
GOOD_KEY = "tg_test_key"
TPM = 1000  # the test key's token budget per minute

# What the gateway reserves for MSG: estimate_prompt_tokens(MSG) = 2 // 4 + 4 * 1 + 3 = 7
PROMPT_ESTIMATE = 7


class FakeKeyStore:
    def __init__(self, down: bool = False):
        self.down = down

    async def lookup(self, raw_key):
        if self.down:
            raise KeyStoreUnavailable("database down")
        if raw_key == GOOD_KEY:
            return ApiKey(id=1, name="test-app", requests_per_minute=60, tokens_per_minute=TPM)
        return None


class FakeLimiter:
    """Records every call. `deny` = bucket prefix that should be refused, e.g. 'rl:tok:'."""

    def __init__(self, deny: str | None = None, down: bool = False):
        self.deny = deny
        self.down = down
        self.takes = []    # (bucket, cost)
        self.adjusts = []  # (bucket, delta)

    async def take(self, bucket, capacity, refill_per_sec, cost=1):
        if self.down:
            raise LimiterUnavailable("redis down")
        self.takes.append((bucket, cost))
        if self.deny and bucket.startswith(self.deny):
            return Decision(allowed=False, remaining=0, retry_after=2.5)
        return Decision(allowed=True, remaining=capacity - cost, retry_after=0)

    async def adjust(self, bucket, capacity, refill_per_sec, delta):
        if self.down:
            raise LimiterUnavailable("redis down")
        self.adjusts.append((bucket, delta))
        return 0.0


class FakeRedis:
    def __init__(self, down: bool = False):
        self.down = down

    async def ping(self):
        if self.down:
            raise ConnectionError("redis down")
        return True


class FakeDB:
    def __init__(self, down: bool = False):
        self.down = down

    async def fetchval(self, query):
        if self.down:
            raise ConnectionError("postgres down")
        return 1


class FakeLedger:
    """Keeps rows in a dict keyed by entry_id, like the real table's primary key."""

    def __init__(self, down: bool = False, spent: dict | None = None):
        self.down = down
        self.rows = {}
        self.write_calls = 0
        self.extra_spent = spent or {}  # pretend earlier spending, e.g. {"p2": Decimal("1.99")}

    async def record(self, row):
        self.write_calls += 1
        if self.down:
            raise LedgerUnavailable("postgres down")
        if row.entry_id in self.rows:  # ON CONFLICT (entry_id) DO NOTHING
            return False
        self.rows[row.entry_id] = row
        return True

    async def spent(self, provider):
        if self.down:
            raise LedgerUnavailable("postgres down")
        total = sum((r.cost_usd for r in self.rows.values() if r.provider == provider), Decimal("0"))
        return total + self.extra_spent.get(provider, Decimal("0"))


class FakeCache:
    """A dict instead of Redis. `down` = every call fails like an unreachable Redis."""

    def __init__(self, down: bool = False):
        self.down = down
        self.entries = {}

    async def get(self, cache_key):
        if self.down:
            raise CacheUnavailable("redis down")
        return self.entries.get(cache_key)

    async def put(self, cache_key, entry):
        if self.down:
            raise CacheUnavailable("redis down")
        self.entries[cache_key] = entry


def sse_events(text: str) -> list[str]:
    return [e for e in text.split("\n\n") if e.strip()]
