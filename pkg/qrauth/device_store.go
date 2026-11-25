package qrauth

import (
	"context"
	"database/sql"
	"database/sql/driver"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/store/sqlstore/upgrades"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// ReceiptPostgresConnector uses the caller's context during transaction start.
func ReceiptPostgresConnector(dsn string) (driver.Connector, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if fallback, ok := config.RuntimeParams["fallback_application_name"]; ok {
		if _, explicit := config.RuntimeParams["application_name"]; !explicit {
			config.RuntimeParams["application_name"] = fallback
		}
		delete(config.RuntimeParams, "fallback_application_name")
	}
	// These lib/pq flags choose wire formats inside that driver.
	delete(config.RuntimeParams, "binary_parameters")
	delete(config.RuntimeParams, "disable_prepared_binary_result")
	// Keep parameter types discovered by the server without pinning named
	// prepared statements to a physical PostgreSQL connection.
	config.DefaultQueryExecMode = pgx.QueryExecModeCacheDescribe
	return stdlib.GetConnector(*config), nil
}

// DeviceStore shares one transaction context between the SDK and QR receipts.
type DeviceStore struct {
	*sqlstore.Container
	db *dbutil.Database
}

func NewDeviceStore(ctx context.Context, raw *sql.DB, driver string, logger waLog.Logger) (*DeviceStore, error) {
	db, err := dbutil.NewWithDB(raw, driver)
	if err != nil {
		return nil, err
	}
	db.UpgradeTable = upgrades.Table
	db.VersionTable = "whatsmeow_version"
	container := sqlstore.NewWithWrappedDB(db, logger)
	if err := container.Upgrade(ctx); err != nil {
		return nil, err
	}
	return &DeviceStore{Container: container, db: db}, nil
}
