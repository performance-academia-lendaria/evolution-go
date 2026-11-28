CREATE TABLE IF NOT EXISTS qr_live_logout_completions (
    instance_id uuid NOT NULL,
    auth_store_id uuid NOT NULL,
    auth_generation uuid NOT NULL,
    jid text NOT NULL,
    credential_fingerprint text NOT NULL,
    client_name text NOT NULL,
    on_connect boolean,
    handled boolean NOT NULL DEFAULT false,
    retry_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (instance_id, auth_store_id, auth_generation, jid, credential_fingerprint)
);
CREATE INDEX IF NOT EXISTS idx_qr_live_logout_completions_owner_due
    ON qr_live_logout_completions (client_name, retry_at);
