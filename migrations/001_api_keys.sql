-- API keys. Only a SHA-256 hash of each key is stored, never the key itself.
CREATE TABLE IF NOT EXISTS api_keys (
    id                  BIGSERIAL PRIMARY KEY,
    name                TEXT        NOT NULL,
    key_hash            TEXT        NOT NULL UNIQUE,
    key_prefix          TEXT        NOT NULL,          -- first characters, to recognise a key in logs
    requests_per_minute INTEGER     NOT NULL DEFAULT 60 CHECK (requests_per_minute > 0),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at          TIMESTAMPTZ                    -- set this to disable a key
);
