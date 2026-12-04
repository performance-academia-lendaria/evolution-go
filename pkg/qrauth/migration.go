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

// ReceiptSQLiteStoreDSN avoids SQLite's uncancellable shared-cache wait.
func ReceiptSQLiteStoreDSN(basePath string) string {
	_, legacy := DeviceStoreConnection("", basePath)
	path, parameters, _ := strings.Cut(legacy, "?")
	parameters = strings.Replace(parameters, "&cache=shared&", "&cache=private&", 1)
	return path + "?" + parameters + "&_pragma=busy_timeout(5000)"
}

// SQLiteMigrationDSN targets the runtime file without implicitly creating it.
func SQLiteMigrationDSN(basePath string, create bool) (string, error) {
	return sqliteMigrationDSN(basePath, create, 5*time.Second)
}

func sqliteMigrationDSN(basePath string, create bool, busyTimeout time.Duration) (string, error) {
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
	return path + "?" + parameters + fmt.Sprintf("&_pragma=busy_timeout(%d)", busyTimeout.Milliseconds()), nil
}

//go:embed postgres.sql
var postgresSchema string

//go:embed sqlite.sql
var sqliteSchema string

//go:embed history_postgres.sql
var postgresHistorySchema string

//go:embed history_sqlite.sql
var sqliteHistorySchema string

//go:embed history_revocation_postgres.sql
var postgresHistoryRevocationSchema string

//go:embed history_revocation_sqlite.sql
var sqliteHistoryRevocationSchema string

//go:embed logout_notification_postgres.sql
var postgresLogoutNotificationSchema string

//go:embed logout_notification_sqlite.sql
var sqliteLogoutNotificationSchema string

// Migrate installs the proof tables without attaching an identity to the store.
func Migrate(ctx context.Context, db *sql.DB, driver string) error {
	switch driver {
	case "postgres":
		return MigratePostgres(ctx, db, postgresSchema+"\n"+postgresHistorySchema+"\n"+postgresHistoryRevocationSchema+"\n"+postgresLogoutNotificationSchema)
	case "sqlite":
		return migrateSQLite(ctx, db)
	default:
		return fmt.Errorf("unsupported QR auth database driver %q", driver)
	}
}

func migrateSQLite(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, sqliteSchema); err != nil {
		return fmt.Errorf("install QR auth tables: %w", err)
	}
	if _, err := tx.ExecContext(ctx, sqliteHistorySchema); err != nil {
		return fmt.Errorf("install QR history notifications: %w", err)
	}
	if _, err := tx.ExecContext(ctx, sqliteHistoryRevocationSchema); err != nil {
		return fmt.Errorf("install QR history revocation outbox: %w", err)
	}
	var installed bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM
		pragma_table_info('qr_auth_history_revocation_outbox', 'main') WHERE name = 'on_connect')`).Scan(&installed); err != nil {
		return err
	}
	if !installed {
		if _, err := tx.ExecContext(ctx, sqliteLogoutNotificationSchema); err != nil {
			return fmt.Errorf("install QR auth logout state: %w", err)
		}
	}
	return tx.Commit()
}

// MigratePostgres runs a single DDL block under one statement timeout.
func MigratePostgres(ctx context.Context, db *sql.DB, ddl string) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	timeout := postgresMigrationTimeout(ctx)
	if _, err := tx.ExecContext(ctx, `SELECT set_config('lock_timeout', $1, true),
		set_config('statement_timeout', $1, true)`, timeout); err != nil {
		return fmt.Errorf("set PostgreSQL migration timeout: %w", err)
	}
	if _, err := tx.ExecContext(ctx, ddl); err != nil {
		return fmt.Errorf("install PostgreSQL QR schema: %w", err)
	}
	return tx.Commit()
}

func postgresMigrationTimeout(ctx context.Context) string {
	if deadline, ok := ctx.Deadline(); ok {
		return fmt.Sprintf("%dms", max(1, time.Until(deadline).Milliseconds()))
	}
	return "30s"
}
