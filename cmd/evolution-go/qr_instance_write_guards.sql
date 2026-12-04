DO $qr_instance_write_guards$
DECLARE
    target_schema name := current_schema();
    label_table regclass := to_regclass(format('%I.labels', target_schema));
BEGIN
    IF to_regclass(format('%I.instances', target_schema)) IS NULL OR
       to_regclass(format('%I.qr_instance_commands', target_schema)) IS NULL THEN
        RAISE EXCEPTION 'initialize the QR instance schema in % before installing its write guards', target_schema;
    END IF;
    IF label_table IS NULL THEN
        RAISE EXCEPTION 'initialize the labels table in % before installing the QR write guards', target_schema;
    END IF;
    PERFORM set_config('search_path', quote_ident(target_schema), true);

    CREATE TABLE IF NOT EXISTS qr_instance_id_guard (
        instance_id uuid PRIMARY KEY,
        retired boolean NOT NULL
    );
    INSERT INTO qr_instance_id_guard (instance_id, retired)
        SELECT DISTINCT instance_id, true FROM qr_instance_commands
        WHERE action = 'delete' AND outcome IN ('deleted', 'absent')
        ON CONFLICT (instance_id) DO UPDATE SET retired = true WHERE NOT qr_instance_id_guard.retired;

    IF EXISTS (SELECT FROM instances i JOIN qr_instance_id_guard guard ON guard.instance_id = i.id WHERE guard.retired) THEN
        RAISE EXCEPTION 'reconcile existing instances with terminal deletion receipts before installing the QR write guards';
    END IF;

    CREATE OR REPLACE FUNCTION reject_retired_qr_instance_id() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $guard$
        DECLARE
            retired boolean;
        BEGIN
            -- Keep this namespace in sync with the QR repository's instance lock.
            PERFORM pg_advisory_xact_lock(hashtextextended(NEW.id::text, 1299755));
            -- The unique index detects a retirement that committed after a
            -- repeatable-read snapshot, even when SELECT could not see it.
            EXECUTE format('INSERT INTO %I.qr_instance_id_guard AS guard (instance_id, retired)
                VALUES ($1, false) ON CONFLICT (instance_id) DO UPDATE SET retired = guard.retired RETURNING retired', TG_TABLE_SCHEMA)
                INTO retired USING NEW.id;
            IF retired THEN
                RAISE EXCEPTION 'QR instance was retired'
                    USING ERRCODE = '23514', CONSTRAINT = 'instances_reject_retired_qr_id';
            END IF;
            RETURN NEW;
        END;
        $guard$;
    REVOKE EXECUTE ON FUNCTION reject_retired_qr_instance_id() FROM PUBLIC;
    DROP TRIGGER IF EXISTS instances_reject_retired_qr_id ON instances;
    CREATE TRIGGER instances_reject_retired_qr_id BEFORE INSERT ON instances
        FOR EACH ROW EXECUTE FUNCTION reject_retired_qr_instance_id();

    CREATE OR REPLACE FUNCTION record_retired_qr_instance_id() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $guard$
        BEGIN
            EXECUTE format('INSERT INTO %I.qr_instance_id_guard AS guard (instance_id, retired)
                VALUES ($1, true) ON CONFLICT (instance_id) DO UPDATE SET retired = true WHERE NOT guard.retired', TG_TABLE_SCHEMA)
                USING NEW.instance_id;
            RETURN NEW;
        END;
        $guard$;
    REVOKE EXECUTE ON FUNCTION record_retired_qr_instance_id() FROM PUBLIC;
    DROP TRIGGER IF EXISTS qr_commands_record_retired_id ON qr_instance_commands;
    CREATE TRIGGER qr_commands_record_retired_id AFTER INSERT OR UPDATE OF outcome ON qr_instance_commands
        FOR EACH ROW WHEN (NEW.action = 'delete' AND NEW.outcome IN ('deleted', 'absent'))
        EXECUTE FUNCTION record_retired_qr_instance_id();

    CREATE INDEX IF NOT EXISTS idx_labels_qr_instance_id ON labels (instance_id);

    -- Preserve historical orphans while enforcing the reference on new writes.
    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_constraint
        WHERE conrelid = label_table AND conname = 'labels_qr_instance_fk'
    ) THEN
        ALTER TABLE labels ADD CONSTRAINT labels_qr_instance_fk
            FOREIGN KEY (instance_id) REFERENCES instances (id) ON DELETE CASCADE NOT VALID;
    END IF;

    -- A foreign key does not recheck an unchanged key on an existing orphan.
    CREATE OR REPLACE FUNCTION require_qr_label_parent() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $guard$
        DECLARE
            parent_exists boolean;
        BEGIN
            EXECUTE format('SELECT EXISTS (SELECT FROM %I.instances WHERE id = $1)', TG_TABLE_SCHEMA)
                INTO parent_exists USING NEW.instance_id;
            IF NOT parent_exists THEN
                RAISE EXCEPTION 'label instance does not exist'
                    USING ERRCODE = '23503', CONSTRAINT = 'labels_qr_instance_fk';
            END IF;
            RETURN NEW;
        END;
        $guard$;
    REVOKE EXECUTE ON FUNCTION require_qr_label_parent() FROM PUBLIC;
    DROP TRIGGER IF EXISTS labels_require_instance_on_update ON labels;
    CREATE TRIGGER labels_require_instance_on_update BEFORE UPDATE ON labels
        FOR EACH ROW WHEN (NEW.instance_id IS NOT NULL) EXECUTE FUNCTION require_qr_label_parent();
END;
$qr_instance_write_guards$;
