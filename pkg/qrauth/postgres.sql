DO $qr_auth_schema$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('qr_auth:migration', 0));

    CREATE TABLE IF NOT EXISTS qr_auth_store_identity (
        singleton integer PRIMARY KEY CHECK (singleton = 1),
        store_id uuid NOT NULL,
        generation uuid NOT NULL
    );

    CREATE TABLE IF NOT EXISTS qr_auth_pairing_attempts (
        attempt_id uuid PRIMARY KEY,
        generation uuid NOT NULL,
        jid text NOT NULL,
        credential_fingerprint text NOT NULL,
        status text NOT NULL CHECK (status IN ('reserved', 'committed', 'abandoned'))
    );
END;
$qr_auth_schema$;
