DO $qr_instance_write_guards$
DECLARE
    target_schema name := current_schema();
    label_table regclass := to_regclass(format('%I.labels', target_schema));
BEGIN
    IF to_regclass(format('%I.instances', target_schema)) IS NULL OR
       to_regclass(format('%I.qr_instance_commands', target_schema)) IS NULL THEN
        RAISE EXCEPTION 'initialize the QR instance schema in % before installing its write guards', target_schema;
    END IF;
    PERFORM set_config('search_path', quote_ident(target_schema), true);

    CREATE OR REPLACE FUNCTION reject_retired_qr_instance_id() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $guard$
        DECLARE
            retired boolean;
        BEGIN
            -- Keep this namespace in sync with the QR repository's instance lock.
            PERFORM pg_advisory_xact_lock(hashtextextended(NEW.id::text, 1299755));
            EXECUTE format('SELECT EXISTS (SELECT FROM %I.qr_instance_commands
                WHERE instance_id = $1 AND action = ''delete'' AND outcome IN (''deleted'', ''absent''))', TG_TABLE_SCHEMA)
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

    -- Preserve historical orphans while enforcing the reference on new writes.
    IF label_table IS NOT NULL AND NOT EXISTS (
        SELECT FROM pg_catalog.pg_constraint
        WHERE conrelid = label_table AND conname = 'labels_qr_instance_fk'
    ) THEN
        ALTER TABLE labels ADD CONSTRAINT labels_qr_instance_fk
            FOREIGN KEY (instance_id) REFERENCES instances (id) ON DELETE CASCADE NOT VALID;
    END IF;
END;
$qr_instance_write_guards$;
