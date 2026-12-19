"""Providers (where requests can go) and routes (which providers serve a model name).

A route is an ordered fallback chain. "chat" tries Ollama first, then DeepSeek.
A model name that is not a route goes straight to the "default" upstream
(UPSTREAM_BASE_URL), exactly like before, so old clients keep working.

"mock-paid" is the mock server on port 9001 pretending to be a paid provider
(see pricing.py). It lets you test the spending cap without spending real money.
"""

import os
from dataclasses import dataclass

import httpx

from gateway.pricing import PRICES


@dataclass(frozen=True)
class Provider:
    name: str
    client: httpx.AsyncClient
    api_key: str


OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://localhost:11434/v1")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.2:1b")
DEEPSEEK_BASE_URL = os.getenv("DEEPSEEK_BASE_URL", "https://api.deepseek.com")
DEEPSEEK_MODEL = os.getenv("DEEPSEEK_MODEL", "deepseek-flash")
DEEPSEEK_API_KEY = os.getenv("DEEPSEEK_API_KEY")  # unset = DeepSeek is simply not used
MOCK_PRIMARY_URL = os.getenv("MOCK_PRIMARY_URL", "http://localhost:9000/v1")
MOCK_BACKUP_URL = os.getenv("MOCK_BACKUP_URL", "http://localhost:9001/v1")
MOCK_PAID_URL = os.getenv("MOCK_PAID_URL", "http://localhost:9001/v1")

# model name the client sends -> [(provider name, model name that provider expects), ...]
ROUTES: dict[str, list[tuple[str, str]]] = {
    "chat": [("ollama", OLLAMA_MODEL), ("deepseek", DEEPSEEK_MODEL)],
    "chat-demo": [("mock-primary", "mock"), ("mock-backup", "mock")],  # free failover demo
    "chat-paid-demo": [("mock-primary", "mock"), ("mock-paid", "mock")],  # spending-cap demo
}


def build_providers(timeout: httpx.Timeout) -> dict[str, Provider]:
    providers = {
        "ollama": Provider("ollama", httpx.AsyncClient(base_url=OLLAMA_BASE_URL, timeout=timeout), "ollama"),
        "mock-primary": Provider("mock-primary", httpx.AsyncClient(base_url=MOCK_PRIMARY_URL, timeout=timeout), "mock"),
        "mock-backup": Provider("mock-backup", httpx.AsyncClient(base_url=MOCK_BACKUP_URL, timeout=timeout), "mock"),
        "mock-paid": Provider("mock-paid", httpx.AsyncClient(base_url=MOCK_PAID_URL, timeout=timeout), "mock"),
    }
    # A paid provider is only used when we know its price, so the ledger and the cap work.
    if DEEPSEEK_API_KEY and "deepseek" in PRICES:
        providers["deepseek"] = Provider(
            "deepseek", httpx.AsyncClient(base_url=DEEPSEEK_BASE_URL, timeout=timeout), DEEPSEEK_API_KEY
        )
    return providers
