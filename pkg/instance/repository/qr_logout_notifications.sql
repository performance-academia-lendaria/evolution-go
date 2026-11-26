ALTER TABLE qr_history_revocations
    ADD COLUMN IF NOT EXISTS on_connect boolean,
    ADD COLUMN IF NOT EXISTS notification_due_at timestamptz,
    ADD COLUMN IF NOT EXISTS notification_pending_at timestamptz,
    ADD COLUMN IF NOT EXISTS notification_claim_id uuid,
    ADD COLUMN IF NOT EXISTS notification_completed_at timestamptz,
    ADD COLUMN IF NOT EXISTS notification_confirmed_destinations jsonb,
    ADD COLUMN IF NOT EXISTS notification_webhook_payload text,
    ADD COLUMN IF NOT EXISTS notification_webhook_payload_finalized boolean;

CREATE INDEX IF NOT EXISTS idx_qr_logout_notifications_pending
    ON qr_history_revocations (client_name, notification_due_at, instance_id)
    WHERE notification_due_at IS NOT NULL AND notification_completed_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_qr_logout_notifications_ready
    ON qr_history_revocations (client_name, COALESCE(notification_due_at, notification_pending_at), instance_id)
    WHERE notification_completed_at IS NULL
        AND (notification_due_at IS NOT NULL OR notification_pending_at IS NOT NULL);
