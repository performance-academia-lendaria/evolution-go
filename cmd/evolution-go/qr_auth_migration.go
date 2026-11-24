package main

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"

	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
)

func installQRAuthSchema(ctx context.Context, postgresDSN string) error {
	var basePath string
	if postgresDSN == "" {
		exe, err := os.Executable()
		if err != nil {
			return err
		}
		basePath = filepath.Dir(exe)
		if err := os.MkdirAll(filepath.Join(basePath, "dbdata"), 0751); err != nil {
			return err
		}
	}
	driver, dsn := qrauth.DeviceStoreConnection(postgresDSN, basePath)
	if driver == "sqlite" {
		dsn += "&_pragma=busy_timeout(5000)"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	return qrauth.Migrate(ctx, db, driver)
}
