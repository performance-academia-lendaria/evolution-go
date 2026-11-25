CREATE TABLE IF NOT EXISTS qr_auth_history_notifications (
    store_id uuid NOT NULL,
    generation uuid NOT NULL,
    instance_id uuid NOT NULL,
    jid text NOT NULL,
    credential_fingerprint text NOT NULL,
    message_id text NOT NULL CHECK (message_id <> ''),
    digest bytea NOT NULL CHECK (octet_length(digest) = 32),
    payload bytea,
    state text NOT NULL DEFAULT 'pending',
    retry_at bigint NOT NULL DEFAULT 0,
    failures integer NOT NULL DEFAULT 0 CHECK (failures >= 0),
    confirmed_destinations text NOT NULL DEFAULT '{}',
    claim_id uuid,
    PRIMARY KEY (store_id, generation, instance_id, jid, credential_fingerprint, message_id),
    CONSTRAINT qr_auth_history_state CHECK (
        (state IN ('pending', 'ready') AND payload IS NOT NULL) OR
        (state = 'receipt_pending' AND payload IS NULL) OR
        (state = 'complete' AND payload IS NULL AND claim_id IS NULL)
    )
);

CREATE INDEX IF NOT EXISTS qr_auth_history_due
    ON qr_auth_history_notifications (store_id, generation, instance_id, jid, credential_fingerprint, retry_at, message_id)
    WHERE state <> 'complete';

CREATE INDEX IF NOT EXISTS qr_auth_history_credential
    ON qr_auth_history_notifications (jid, credential_fingerprint);
