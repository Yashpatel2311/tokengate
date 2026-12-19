-- Usage ledger: one row per answered request, with its tokens and its cost.
-- entry_id is made by the gateway (never by the client), once per request. Writing the
-- same entry twice (for example, retrying an INSERT whose reply got lost) changes nothing,
-- because the INSERT uses ON CONFLICT (entry_id) DO NOTHING.
CREATE TABLE IF NOT EXISTS usage_ledger (
    entry_id          UUID          PRIMARY KEY,
    request_id        TEXT          NOT NULL,               -- the id in the logs (may come from the client)
    key_id            BIGINT        NOT NULL REFERENCES api_keys (id),
    provider          TEXT          NOT NULL,               -- who answered: ollama, deepseek, mock-paid, ...
    model             TEXT          NOT NULL,               -- what the client asked for, e.g. "chat"
    provider_model    TEXT          NOT NULL,               -- what the provider was asked for, e.g. "llama3.2:1b"
    outcome           TEXT          NOT NULL,               -- ok, client_disconnected, upstream_dropped, ...
    prompt_tokens     INTEGER       NOT NULL CHECK (prompt_tokens >= 0),
    completion_tokens INTEGER       NOT NULL CHECK (completion_tokens >= 0),
    usage_source      TEXT          NOT NULL,               -- provider (real numbers) or estimated
    cost_usd          NUMERIC(12,6) NOT NULL CHECK (cost_usd >= 0),  -- exact decimal, never float, for money
    created_at        TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS usage_ledger_provider_idx ON usage_ledger (provider);
CREATE INDEX IF NOT EXISTS usage_ledger_request_id_idx ON usage_ledger (request_id);
