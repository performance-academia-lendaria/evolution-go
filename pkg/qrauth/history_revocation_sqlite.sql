CREATE TABLE IF NOT EXISTS qr_auth_history_revocation_outbox (
    store_id TEXT NOT NULL,
    generation TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    jid TEXT NOT NULL CHECK (jid <> ''),
    credential_fingerprint TEXT NOT NULL CHECK (length(credential_fingerprint) = 64 AND credential_fingerprint NOT GLOB '*[^0-9a-f]*'),
    client_name TEXT NOT NULL CHECK (trim(client_name) <> ''),
    confirmed_at INTEGER NOT NULL,
    retry_at INTEGER NOT NULL,
    claim_id TEXT,
    reconciled_at INTEGER,
    PRIMARY KEY (store_id, generation, instance_id, jid, credential_fingerprint),
    CHECK (reconciled_at IS NULL OR claim_id IS NULL)
) STRICT;

CREATE INDEX IF NOT EXISTS qr_auth_history_revocation_due
    ON qr_auth_history_revocation_outbox (client_name, store_id, generation, retry_at, instance_id)
    WHERE reconciled_at IS NULL;
