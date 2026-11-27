package qrauth

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/store/sqlstore/upgrades"
	waLog "go.mau.fi/whatsmeow/util/log"
)

var errReceiptPostgresConfig = errors.New("invalid PostgreSQL authentication store configuration")

// ReceiptPostgresConnector uses the caller's context during transaction start.
func ReceiptPostgresConnector(dsn string) (driver.Connector, error) {
	config, err := receiptPostgresConfig(dsn)
	if err != nil {
		return nil, err
	}
	return stdlib.GetConnector(*config), nil
}

func receiptPostgresConfig(dsn string) (*pgx.ConnConfig, error) {
	dsn, err := withLegacyPostgresDefaults(dsn)
	if err != nil {
		return nil, err
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		// pgx may include the supplied URL, including a query-string password.
		return nil, errReceiptPostgresConfig
	}
	// lib/pq accepts required TLS and explicit plaintext, but its TLS
	// modes never fall back to a plaintext TCP connection.
	hasTLS := config.TLSConfig != nil || slices.ContainsFunc(config.Fallbacks, func(fallback *pgconn.FallbackConfig) bool {
		return fallback.TLSConfig != nil
	})
	if hasTLS {
		network, _ := pgconn.NetworkAddress(config.Host, config.Port)
		if config.TLSConfig == nil && network == "tcp" {
			return nil, errReceiptPostgresConfig
		}
		plainTCP := func(fallback *pgconn.FallbackConfig) bool {
			network, _ := pgconn.NetworkAddress(fallback.Host, fallback.Port)
			return network == "tcp" && fallback.TLSConfig == nil
		}
		if slices.ContainsFunc(config.Fallbacks, plainTCP) {
			config.Fallbacks = slices.DeleteFunc(config.Fallbacks, plainTCP)
			verifyPostgresRootCA(config.TLSConfig)
			for _, fallback := range config.Fallbacks {
				verifyPostgresRootCA(fallback.TLSConfig)
			}
		}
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
	return config, nil
}

// Required TLS in lib/pq verifies the chain when a root CA is configured.
func verifyPostgresRootCA(config *tls.Config) {
	if config == nil || config.RootCAs == nil || !config.InsecureSkipVerify ||
		config.VerifyConnection != nil || config.VerifyPeerCertificate != nil {
		return
	}
	config.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 {
			return errors.New("PostgreSQL did not present a TLS certificate")
		}
		intermediates := x509.NewCertPool()
		for _, certificate := range state.PeerCertificates[1:] {
			intermediates.AddCert(certificate)
		}
		_, err := state.PeerCertificates[0].Verify(x509.VerifyOptions{
			Roots: config.RootCAs, Intermediates: intermediates,
		})
		return err
	}
}

func withLegacyPostgresDefaults(dsn string) (string, error) {
	useHost := os.Getenv("PGHOST") == ""
	useTLS := os.Getenv("PGSSLMODE") == ""
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		address, err := url.Parse(dsn)
		if err != nil {
			return "", errReceiptPostgresConfig
		}
		params, err := url.ParseQuery(address.RawQuery)
		if err != nil {
			return "", errReceiptPostgresConfig
		}
		if useHost && address.Hostname() == "" && !params.Has("host") {
			params.Set("host", "localhost")
		}
		if useTLS && !params.Has("sslmode") {
			params.Set("sslmode", "require")
		}
		address.RawQuery = params.Encode()
		return address.String(), nil
	}
	if useHost {
		dsn = "host=localhost " + dsn
	}
	if useTLS {
		dsn = "sslmode=require " + dsn
	}
	return dsn, nil
}

// DeviceStore shares one transaction context between the SDK and QR receipts.
type DeviceStore struct {
	*sqlstore.Container
	db *dbutil.Database
}

func NewDeviceStore(ctx context.Context, raw *sql.DB, driver string, logger waLog.Logger) (*DeviceStore, error) {
	devices, err := wrapDeviceStore(raw, driver, logger)
	if err != nil {
		return nil, err
	}
	if err := devices.Upgrade(ctx); err != nil {
		return nil, err
	}
	return devices, nil
}

func wrapDeviceStore(raw *sql.DB, driver string, logger waLog.Logger) (*DeviceStore, error) {
	db, err := dbutil.NewWithDB(raw, driver)
	if err != nil {
		return nil, err
	}
	db.UpgradeTable = upgrades.Table
	db.VersionTable = "whatsmeow_version"
	container := sqlstore.NewWithWrappedDB(db, logger)
	return &DeviceStore{Container: container, db: db}, nil
}

// OpenDeviceStoreForRevocation polls the existing schema without initializing
// the SDK tables or creating a missing SQLite file.
func OpenDeviceStoreForRevocation(postgresDSN, basePath string) (*DeviceStore, error) {
	return openExistingDeviceStore(postgresDSN, basePath, 5*time.Second)
}

// OpenDeviceStoreForUnlink opens the existing store without waiting in SQLite on a file lock.
func OpenDeviceStoreForUnlink(postgresDSN, basePath string) (*DeviceStore, error) {
	return openExistingDeviceStore(postgresDSN, basePath, 0)
}

func openExistingDeviceStore(postgresDSN, basePath string, sqliteBusyTimeout time.Duration) (*DeviceStore, error) {
	dialect := "postgres"
	var raw *sql.DB
	if postgresDSN != "" {
		connector, err := ReceiptPostgresConnector(postgresDSN)
		if err != nil {
			return nil, err
		}
		raw = sql.OpenDB(connector)
	} else {
		dialect = "sqlite"
		dsn, err := sqliteMigrationDSN(basePath, false, sqliteBusyTimeout)
		if err != nil {
			return nil, err
		}
		raw, err = sql.Open(dialect, strings.Replace(dsn, "&cache=shared&", "&cache=private&", 1))
		if err != nil {
			return nil, err
		}
	}
	raw.SetMaxOpenConns(1)
	devices, err := wrapDeviceStore(raw, dialect, nil)
	if err != nil {
		_ = raw.Close()
	}
	return devices, err
}
