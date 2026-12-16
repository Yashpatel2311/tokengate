-- Per-key token budget: how many LLM tokens (prompt + completion) a key may use per minute.
ALTER TABLE api_keys
    ADD COLUMN IF NOT EXISTS tokens_per_minute INTEGER NOT NULL DEFAULT 20000
    CHECK (tokens_per_minute > 0);
