CREATE TABLE IF NOT EXISTS qr_logout_fallbacks (
    instance_id uuid NOT NULL,
    auth_store_id uuid NOT NULL,
    auth_generation uuid NOT NULL,
    jid text NOT NULL,
    credential_fingerprint text NOT NULL,
    client_name text NOT NULL,
    on_connect boolean,
    PRIMARY KEY (instance_id, auth_store_id, auth_generation, jid, credential_fingerprint)
);
CREATE INDEX IF NOT EXISTS idx_qr_logout_fallbacks_owner
    ON qr_logout_fallbacks (client_name);
