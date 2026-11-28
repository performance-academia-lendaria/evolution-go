package instance_repository

import _ "embed"

//go:embed qr_history_revocations.sql
var historyRevocationSchema string

//go:embed qr_logout_notifications.sql
var logoutNotificationSchema string

//go:embed qr_logout_intents.sql
var logoutIntentSchema string

//go:embed qr_logout_fallbacks.sql
var logoutFallbackSchema string

// QRHistoryRevocationSchema is applied by the explicit QR instance migration.
var QRHistoryRevocationSchema = historyRevocationSchema + "\n" + logoutNotificationSchema + "\n" + logoutIntentSchema + "\n" + logoutFallbackSchema
