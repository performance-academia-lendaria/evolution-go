DO $qr_logout_intents_schema$
DECLARE
    target_schema name := current_schema();
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('qr_instance_commands:migration', 0));
    IF to_regclass(format('%I.qr_history_revocations', target_schema)) IS NULL THEN
        RAISE EXCEPTION 'initialize the QR revocation queue in % before creating logout intents', target_schema;
    END IF;
    IF EXISTS (
        SELECT FROM pg_catalog.pg_class
        WHERE oid = to_regclass(format('%I.qr_logout_intents', target_schema))
          AND (relkind <> 'r' OR relpersistence <> 'p')
    ) THEN
        RAISE EXCEPTION 'QR logout intents in % must use a permanent logged table', target_schema;
    END IF;
    IF EXISTS (
        SELECT FROM pg_catalog.pg_constraint
        WHERE conrelid = to_regclass(format('%I.qr_logout_intents', target_schema))
          AND contype = 'f'
    ) THEN
        RAISE EXCEPTION 'QR logout intents in % must be independent of delivery row locks', target_schema;
    END IF;
    PERFORM set_config('search_path', quote_ident(target_schema), true);

    CREATE TABLE IF NOT EXISTS qr_logout_intents (
        instance_id uuid NOT NULL,
        auth_store_id uuid NOT NULL,
        auth_generation uuid NOT NULL,
        jid text NOT NULL,
        credential_fingerprint text NOT NULL,
        client_name text NOT NULL CHECK (btrim(client_name) <> ''),
        on_connect boolean,
        created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
        retry_at timestamptz NOT NULL DEFAULT statement_timestamp(),
        PRIMARY KEY (instance_id, auth_store_id, auth_generation, jid, credential_fingerprint)
    );
    CREATE INDEX IF NOT EXISTS idx_qr_logout_intents_pending
        ON qr_logout_intents (client_name, retry_at, instance_id);
END;
$qr_logout_intents_schema$;
