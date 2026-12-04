ALTER TABLE main.qr_auth_history_revocation_outbox
    ADD COLUMN on_connect INTEGER CHECK (on_connect IN (0, 1));
