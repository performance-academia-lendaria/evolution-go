DO $qr_auth_schema$
DECLARE
    target_schema name := current_schema();
    relation_name text;
    relation_schema name;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('qr_auth:migration', 0));

    FOREACH relation_name IN ARRAY ARRAY['whatsmeow_device', 'whatsmeow_version'] LOOP
        SELECT nspname INTO relation_schema
        FROM pg_catalog.pg_class
        JOIN pg_catalog.pg_namespace ON pg_namespace.oid = pg_class.relnamespace
        WHERE pg_class.oid = to_regclass(relation_name);

        IF relation_schema IS NOT NULL AND relation_schema <> target_schema THEN
            RAISE EXCEPTION 'the credential table % is in schema %, outside the configured schema %',
                relation_name, relation_schema, target_schema;
        END IF;
    END LOOP;
    PERFORM set_config('search_path', quote_ident(target_schema), true);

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
