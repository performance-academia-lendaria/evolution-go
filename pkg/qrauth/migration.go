package qrauth

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"strings"
	"time"
)

// DeviceStoreConnection points at the whatsmeow credential store.
func DeviceStoreConnection(postgresDSN, basePath string) (driver, dsn string) {
	if postgresDSN != "" {
		return "postgres", postgresDSN
	}
	// Preserve SQLite's existing interpretation of paths to the saved credentials.
	return "sqlite", fmt.Sprintf("file:%s/dbdata/main.db?_pragma=foreign_keys(1)&_busy_timeout=5000&cache=shared&mode=rwc&_journal_mode=WAL", basePath)
}

// SQLiteMigrationDSN targets the runtime file without implicitly creating it.
func SQLiteMigrationDSN(basePath string, create bool) (string, error) {
	if strings.Contains(basePath, "?") {
		return "", fmt.Errorf("SQLite device store directory %q contains an ambiguous URI query delimiter", basePath)
	}
	if create && strings.ContainsAny(basePath, "#%") {
		return "", fmt.Errorf("SQLite device store directory %q can resolve outside the fresh store path", basePath)
	}
	_, dsn := DeviceStoreConnection("", basePath)
	path, parameters, _ := strings.Cut(dsn, "?")
	path, _, _ = strings.Cut(path, "#")
	if !create {
		parameters = strings.Replace(parameters, "&mode=rwc&", "&mode=rw&", 1)
	}
	return path + "?" + parameters + "&_pragma=busy_timeout(5000)", nil
}

//go:embed postgres.sql
var postgresSchema string

//go:embed sqlite.sql
var sqliteSchema string

// Migrate installs the proof tables without attaching an identity to the store.
func Migrate(ctx context.Context, db *sql.DB, driver string) error {
	var ddl string
	var options *sql.TxOptions
	switch driver {
	case "postgres":
		ddl = postgresSchema
		options = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	case "sqlite":
		ddl = sqliteSchema
	default:
		return fmt.Errorf("unsupported QR auth database driver %q", driver)
	}

	tx, err := db.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if driver == "postgres" {
		timeout := PostgresMigrationTimeout(ctx)
		if _, err := tx.ExecContext(ctx, `SELECT set_config('lock_timeout', $1, true),
			set_config('statement_timeout', $1, true)`, timeout); err != nil {
			return fmt.Errorf("set QR auth migration timeout: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("install QR auth tables: %w", err)
	}
	return tx.Commit()
}

// PostgresMigrationTimeout bounds server-side work after the client disconnects.
func PostgresMigrationTimeout(ctx context.Context) string {
	if deadline, ok := ctx.Deadline(); ok {
		return fmt.Sprintf("%dms", max(1, time.Until(deadline).Milliseconds()))
	}
	return "30s"
}
