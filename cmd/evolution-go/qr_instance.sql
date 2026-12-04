DO $qr_instance_schema$
DECLARE
    target_schema name := current_schema();
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('qr_instance_commands:migration', 0));

    IF to_regclass(format('%I.instances', target_schema)) IS NULL THEN
        RAISE EXCEPTION 'initialize the base Evolution Go instance schema in % before installing the QR schema', target_schema;
    END IF;
    PERFORM set_config('search_path', quote_ident(target_schema), true);

    ALTER TABLE instances
        ADD COLUMN IF NOT EXISTS pending_pairing_jid text,
        ADD COLUMN IF NOT EXISTS pending_pairing_checkpoint jsonb,
        ADD COLUMN IF NOT EXISTS qr_auth_store_id uuid,
        ADD COLUMN IF NOT EXISTS qr_auth_generation uuid,
        ADD COLUMN IF NOT EXISTS qr_credential_fingerprint text,
        ADD COLUMN IF NOT EXISTS legacy_logout_receipt_id uuid,
        ADD COLUMN IF NOT EXISTS qr_lease_owner uuid,
        ADD COLUMN IF NOT EXISTS qr_lease_generation bigint NOT NULL DEFAULT 0,
        ADD COLUMN IF NOT EXISTS qr_lease_expires_at timestamptz;

    CREATE TABLE IF NOT EXISTS qr_instance_commands (
        instance_id uuid NOT NULL,
        action text NOT NULL,
        operation_id uuid NOT NULL,
        client_name text NOT NULL,
        fingerprint char(64) NOT NULL,
        outcome text NOT NULL,
        created_at timestamptz NOT NULL,
        PRIMARY KEY (instance_id, action, operation_id),
        CONSTRAINT qr_command_action CHECK (action IN ('create', 'delete')),
        CONSTRAINT qr_command_outcome CHECK (
            (action = 'create' AND outcome = 'created') OR
            (action = 'delete' AND outcome IN ('deleted', 'absent', 'kept'))
        )
    );

    ALTER TABLE qr_instance_commands
        ADD COLUMN IF NOT EXISTS unlink_jid text,
        ADD COLUMN IF NOT EXISTS unlink_credential_fingerprint text,
        ADD COLUMN IF NOT EXISTS unlink_auth_store text,
        ADD COLUMN IF NOT EXISTS unlink_reconciliation_required boolean NOT NULL DEFAULT false,
        ADD COLUMN IF NOT EXISTS unlink_proxy text,
        ADD COLUMN IF NOT EXISTS unlink_due_at timestamptz,
        ADD COLUMN IF NOT EXISTS unlink_completed_at timestamptz;

    CREATE INDEX IF NOT EXISTS idx_qr_unlink_pending
        ON qr_instance_commands (client_name, unlink_due_at) WHERE unlink_due_at IS NOT NULL;

    IF EXISTS (
        SELECT 1 FROM qr_instance_commands
        WHERE unlink_due_at IS NOT NULL AND unlink_credential_fingerprint IS NULL
            AND NOT unlink_reconciliation_required
    ) THEN
        RAISE EXCEPTION 'pending device unlinks without credential proof must be reconciled before upgrading';
    END IF;

    CREATE TABLE IF NOT EXISTS qr_auth_store_bindings (
        store_id uuid PRIMARY KEY,
        generation uuid NOT NULL,
        status text NOT NULL,
        verified_at timestamptz,
        CONSTRAINT qr_auth_store_binding_status CHECK (status IN ('active', 'blocked')),
        CONSTRAINT qr_auth_store_binding_verified CHECK (status <> 'active' OR verified_at IS NOT NULL)
    );

    CREATE TABLE IF NOT EXISTS qr_device_unlink_jobs (
        instance_id uuid NOT NULL,
        operation_id uuid NOT NULL,
        origin text NOT NULL,
        client_name text NOT NULL,
        auth_store_id uuid NOT NULL,
        auth_generation uuid NOT NULL,
        jid text NOT NULL,
        credential_fingerprint text NOT NULL,
        required_proxy_ref text,
        retry_at timestamptz NOT NULL,
        remote_confirmed_at timestamptz,
        cleanup_completed_at timestamptz,
        PRIMARY KEY (instance_id, operation_id, origin),
        CONSTRAINT qr_device_unlink_origin CHECK (origin IN ('logout', 'delete')),
        CONSTRAINT qr_device_unlink_cleanup CHECK (cleanup_completed_at IS NULL OR remote_confirmed_at IS NOT NULL)
    );

    CREATE INDEX IF NOT EXISTS idx_qr_device_unlink_pending
        ON qr_device_unlink_jobs (client_name, retry_at) WHERE cleanup_completed_at IS NULL;
END;
$qr_instance_schema$;
