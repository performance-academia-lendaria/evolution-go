package instance_repository

import _ "embed"

// QRHistoryRevocationSchema is applied by the explicit QR instance migration.
//
//go:embed qr_history_revocations.sql
var QRHistoryRevocationSchema string
