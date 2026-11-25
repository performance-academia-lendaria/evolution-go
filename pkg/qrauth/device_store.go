package qrauth

import (
	"context"
	"database/sql"

	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/store/sqlstore/upgrades"
	waLog "go.mau.fi/whatsmeow/util/log"
)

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
