CREATE TABLE IF NOT EXISTS qr_auth_history_notifications (
    store_id TEXT NOT NULL,
    generation TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    jid TEXT NOT NULL,
    credential_fingerprint TEXT NOT NULL,
    message_id TEXT NOT NULL CHECK (message_id <> ''),
    digest BLOB NOT NULL CHECK (typeof(digest) = 'blob' AND length(digest) = 32),
    payload BLOB,
    state TEXT NOT NULL DEFAULT 'pending',
    retry_at INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0 CHECK (failures >= 0),
    confirmed_destinations TEXT NOT NULL DEFAULT '{}',
    claim_id TEXT,
    PRIMARY KEY (store_id, generation, instance_id, jid, credential_fingerprint, message_id),
    CONSTRAINT qr_auth_history_state CHECK (
        (state IN ('pending', 'ready') AND typeof(payload) = 'blob') OR
        (state = 'receipt_pending' AND payload IS NULL) OR
        (state = 'complete' AND payload IS NULL AND claim_id IS NULL)
    )
) STRICT;

CREATE INDEX IF NOT EXISTS qr_auth_history_due
    ON qr_auth_history_notifications (store_id, generation, instance_id, jid, credential_fingerprint, retry_at, message_id)
    WHERE state <> 'complete';

CREATE INDEX IF NOT EXISTS qr_auth_history_credential
    ON qr_auth_history_notifications (jid, credential_fingerprint);
