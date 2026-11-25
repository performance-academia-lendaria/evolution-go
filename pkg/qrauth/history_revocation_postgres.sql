CREATE TABLE IF NOT EXISTS qr_auth_history_revocation_outbox (
    store_id uuid NOT NULL,
    generation uuid NOT NULL,
    instance_id uuid NOT NULL,
    jid text NOT NULL CHECK (jid <> ''),
    credential_fingerprint text NOT NULL CHECK (credential_fingerprint ~ '^[0-9a-f]{64}$'),
    client_name text NOT NULL CHECK (btrim(client_name) <> ''),
    confirmed_at bigint NOT NULL,
    retry_at bigint NOT NULL,
    claim_id uuid,
    reconciled_at bigint,
    PRIMARY KEY (store_id, generation, instance_id, jid, credential_fingerprint),
    CHECK (reconciled_at IS NULL OR claim_id IS NULL)
);

CREATE INDEX IF NOT EXISTS qr_auth_history_revocation_due
    ON qr_auth_history_revocation_outbox (client_name, store_id, generation, retry_at, instance_id)
    WHERE reconciled_at IS NULL;
