DO $qr_history_revocations_schema$
DECLARE
    target_schema name := current_schema();
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('qr_instance_commands:migration', 0));
    IF to_regclass(format('%I.instances', target_schema)) IS NULL THEN
        RAISE EXCEPTION 'initialize the instance schema in % before creating the history revocation queue', target_schema;
    END IF;
    PERFORM set_config('search_path', quote_ident(target_schema), true);

    CREATE TABLE IF NOT EXISTS qr_history_revocations (
        instance_id uuid NOT NULL,
        auth_store_id uuid NOT NULL,
        auth_generation uuid NOT NULL,
        jid text NOT NULL CHECK (jid <> ''),
        credential_fingerprint text NOT NULL CHECK (credential_fingerprint ~ '^[0-9a-f]{64}$'),
        client_name text NOT NULL CHECK (btrim(client_name) <> ''),
        confirmed_at timestamptz NOT NULL DEFAULT statement_timestamp(),
        retry_at timestamptz NOT NULL DEFAULT statement_timestamp(),
        claim_id uuid,
        completed_at timestamptz,
        PRIMARY KEY (instance_id, auth_store_id, auth_generation, jid, credential_fingerprint),
        CONSTRAINT qr_history_revocation_completion CHECK (completed_at IS NULL OR claim_id IS NULL)
    );
    CREATE INDEX IF NOT EXISTS idx_qr_history_revocations_pending
        ON qr_history_revocations (client_name, retry_at, instance_id) WHERE completed_at IS NULL;
END;
$qr_history_revocations_schema$;
