"""Prices and spending caps.

Prices are US dollars per 1 million tokens, the way providers publish them.
Money uses Decimal, never float: 0.1 + 0.2 is exactly 0.3 in Decimal, but not in float.

DeepSeek has no default price on purpose: prices change, so you must copy them from
DeepSeek's pricing page into DEEPSEEK_PRICE_IN_PER_M / DEEPSEEK_PRICE_OUT_PER_M.
Without both, DeepSeek is not used at all (see providers.build_providers).
"""

import os
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal


@dataclass(frozen=True)
class Price:
    input_per_m: Decimal   # $ per 1M prompt tokens
    output_per_m: Decimal  # $ per 1M completion tokens


FREE = Price(Decimal("0"), Decimal("0"))


def price_from_env(prefix: str) -> Price | None:
    raw_in, raw_out = os.getenv(f"{prefix}_PRICE_IN_PER_M"), os.getenv(f"{prefix}_PRICE_OUT_PER_M")
    if raw_in is None or raw_out is None:
        return None
    return Price(Decimal(raw_in), Decimal(raw_out))


PRICES: dict[str, Price] = {
    "default": FREE,
    "cache": FREE,         # answered from the exact cache: no provider was called
    "ollama": FREE,        # runs on your own Mac
    "mock-primary": FREE,
    "mock-backup": FREE,
    # A made-up, very high price so the $2 cap is reached after a few demo requests.
    "mock-paid": Price(Decimal(os.getenv("MOCK_PAID_PRICE_IN_PER_M", "10000")),
                       Decimal(os.getenv("MOCK_PAID_PRICE_OUT_PER_M", "30000"))),
}
_deepseek = price_from_env("DEEPSEEK")
if _deepseek is not None:
    PRICES["deepseek"] = _deepseek

# Providers that cost real money, and how much they may spend in total (from the ledger).
SPEND_CAPS: dict[str, Decimal] = {
    "deepseek": Decimal(os.getenv("DEEPSEEK_SPEND_CAP_USD", "2")),
    "mock-paid": Decimal(os.getenv("MOCK_PAID_SPEND_CAP_USD", "2")),
}

_MICRO = Decimal("0.000001")  # the ledger keeps 6 decimal places


def cost_usd(provider: str, prompt_tokens: int, completion_tokens: int) -> Decimal | None:
    """Cost of one request, or None if we have no price for this provider."""
    price = PRICES.get(provider)
    if price is None:
        return None
    total = (prompt_tokens * price.input_per_m + completion_tokens * price.output_per_m) / Decimal(1_000_000)
    return total.quantize(_MICRO, rounding=ROUND_HALF_UP)
