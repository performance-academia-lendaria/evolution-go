package qrauth

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
)

// DeviceStoreConnection points at the whatsmeow credential store.
func DeviceStoreConnection(postgresDSN, basePath string) (driver, dsn string) {
	if postgresDSN != "" {
		return "postgres", postgresDSN
	}
	// Preserve SQLite's existing interpretation of paths to the saved credentials.
	return "sqlite", fmt.Sprintf("file:%s/dbdata/main.db?_pragma=foreign_keys(1)&_busy_timeout=5000&cache=shared&mode=rwc&_journal_mode=WAL", basePath)
}

//go:embed postgres.sql
var postgresSchema string

//go:embed sqlite.sql
var sqliteSchema string

// Migrate installs the proof tables without attaching an identity to the store.
func Migrate(ctx context.Context, db *sql.DB, driver string) error {
	var ddl string
	switch driver {
	case "postgres":
		ddl = postgresSchema
	case "sqlite":
		ddl = sqliteSchema
	default:
		return fmt.Errorf("unsupported QR auth database driver %q", driver)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("install QR auth tables: %w", err)
	}
	return tx.Commit()
}
