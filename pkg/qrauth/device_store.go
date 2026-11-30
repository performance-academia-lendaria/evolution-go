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
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/lib/pq"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/store/sqlstore/upgrades"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

var errReceiptPostgresConfig = errors.New("invalid PostgreSQL authentication store configuration")

// Consume each quoted or escaped value before looking for the next option.
var postgresKeywordOption = regexp.MustCompile(`(?s)^[\s\v\pZ]*([^=\s\v\pZ]+)[\s\v\pZ]*=[\s\v\pZ]*('(?:[^'\\]|\\.)*'|(?:\\.|[^'\\\s\v\pZ])(?:\\.|[^\\\s\v\pZ])*|$)`)
var postgresOptionEscape = regexp.MustCompile(`(?s)\\(.)`)
var postgresOptionQuote = strings.NewReplacer(`\`, `\\`, "'", `\'`)

// ReceiptPostgresConnector uses the caller's context during transaction start.
func ReceiptPostgresConnector(dsn string) (driver.Connector, error) {
	config, err := receiptPostgresConfig(dsn)
	if err != nil {
		return nil, err
	}
	return stdlib.GetConnector(*config), nil
}

func receiptPostgresConfig(dsn string) (*pgx.ConnConfig, error) {
	inline := readInlinePostgresTLS(dsn)
	if inline != nil {
		dsn = inline.driverDSN
	}
	dsn, err := withLegacyPostgresDefaults(dsn)
	if err != nil {
		return nil, err
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		// pgx may include the supplied URL, including a query-string password.
		return nil, errReceiptPostgresConfig
	}
	// The pinned pgx version does not read PGOPTIONS. Keep the same startup
	// options as the legacy connector, including an explicit DSN override.
	if _, explicit := config.RuntimeParams["options"]; !explicit {
		if options := os.Getenv("PGOPTIONS"); options != "" {
			config.RuntimeParams["options"] = options
		}
	}
	// lib/pq sends these defaults separately so they take precedence over
	// values supplied in the options string.
	if _, explicit := config.RuntimeParams["client_encoding"]; !explicit {
		config.RuntimeParams["client_encoding"] = "UTF8"
	}
	if _, explicit := config.RuntimeParams["datestyle"]; !explicit {
		config.RuntimeParams["datestyle"] = "ISO, MDY"
	}
	// lib/pq accepts required TLS and explicit plaintext, but its TLS
	// modes never fall back to a plaintext TCP connection.
	hasTLS := config.TLSConfig != nil || slices.ContainsFunc(config.Fallbacks, func(fallback *pgconn.FallbackConfig) bool {
		return fallback.TLSConfig != nil
	})
	if hasTLS {
		if inline != nil {
			if err := inline.configure(config); err != nil {
				return nil, err
			}
		}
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
		if params.Get("options") == "" {
			params.Del("options") // lib/pq ignores empty URL values.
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
	return openExistingDeviceStore(postgresDSN, basePath, 5*time.Second, openReceiptPostgresDB)
}

// OpenDeviceStoreForUnlink upgrades an initialized store without an unbounded SQLite busy wait.
func OpenDeviceStoreForUnlink(ctx context.Context, postgresDSN, basePath string) (*DeviceStore, error) {
	dialect := dbutil.SQLite
	if postgresDSN != "" {
		dialect = dbutil.Postgres
	}
	var devices *DeviceStore
	err := retryAuthContention(ctx, dialect, func() error {
		opened, err := openExistingDeviceStore(postgresDSN, basePath, 0, func(dsn string) (*sql.DB, error) {
			// Use the same TLS settings as the live legacy credential store.
			return OpenPostgresMigration(ctx, dsn)
		})
		if err != nil {
			return err
		}
		defer func() {
			// A SQLite upgrade that fails at COMMIT can leave the transaction open.
			if devices == nil {
				opened.Close()
			}
		}()
		// A blank store cannot tell us whether the original credential is absent.
		if _, err := opened.db.Exec(ctx, "SELECT jid FROM whatsmeow_device WHERE false"); err != nil {
			return err
		}
		if err := opened.Upgrade(ctx); err != nil {
			return err
		}
		devices = opened
		return nil
	})
	return devices, err
}

// GetUnlinkDevice reads a saved credential while retrying contention within ctx.
func (s *DeviceStore) GetUnlinkDevice(ctx context.Context, jid types.JID) (*store.Device, error) {
	var device *store.Device
	err := s.retryAuthWrite(ctx, func() error {
		var err error
		device, err = s.GetDevice(ctx, jid)
		return err
	})
	return device, err
}

type inlinePostgresTLS struct {
	legacyDSN  string
	driverDSN  string
	root       string
	clientCert string
	clientKey  string
}

func postgresInlineTLSDSN(dsn string) (string, bool) {
	inline := readInlinePostgresTLS(dsn)
	if inline == nil {
		return "", false
	}
	return inline.legacyDSN, true
}

func readInlinePostgresTLS(dsn string) *inlinePostgresTLS {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		var err error
		dsn, err = pq.ParseURL(dsn)
		if err != nil {
			return nil
		}
	}
	if !strings.Contains(dsn, "sslinline") {
		return nil
	}
	settings := map[string]string{
		"sslmode": os.Getenv("PGSSLMODE"), "sslrootcert": os.Getenv("PGSSLROOTCERT"),
		"sslcert": os.Getenv("PGSSLCERT"), "sslkey": os.Getenv("PGSSLKEY"),
	}
	var driverDSN strings.Builder
	for remaining := strings.TrimSpace(dsn); remaining != ""; {
		option := postgresKeywordOption.FindStringSubmatch(remaining)
		if option == nil {
			return nil
		}
		key, value := option[1], option[2]
		if strings.HasPrefix(value, "'") {
			value = value[1 : len(value)-1]
		}
		value = postgresOptionEscape.ReplaceAllString(value, "$1")
		switch key {
		case "sslinline", "sslmode", "sslrootcert", "sslcert", "sslkey":
			settings[key] = value
		default:
			writePostgresOption(&driverDSN, key, value)
		}
		remaining = strings.TrimSpace(remaining[len(option[0]):])
	}
	if settings["sslinline"] != "true" {
		return nil
	}
	mode, root := settings["sslmode"], settings["sslrootcert"]
	if mode == "" {
		mode = "require"
	}
	if root != "" && mode == "require" {
		// lib/pq's require mode checks for a file even with sslinline enabled.
		// Select explicit chain verification so the configured PEM is honored.
		mode = "verify-ca"
		dsn += " sslmode=" + mode
	}
	// pgx builds the verification policy from sslmode. Load the supplied PEM
	// into that policy without interpreting it, or inherited TLS values, as paths.
	driverDSN.WriteString("sslrootcert='' sslcert='' sslkey='' ")
	writePostgresOption(&driverDSN, "sslmode", mode)
	return &inlinePostgresTLS{
		legacyDSN: dsn, driverDSN: strings.TrimSpace(driverDSN.String()), root: root,
		clientCert: settings["sslcert"], clientKey: settings["sslkey"],
	}
}

func writePostgresOption(dsn *strings.Builder, key, value string) {
	dsn.WriteString(key)
	dsn.WriteString("='")
	dsn.WriteString(postgresOptionQuote.Replace(value))
	dsn.WriteString("' ")
}

func (i *inlinePostgresTLS) configure(config *pgx.ConnConfig) error {
	certificate, err := tls.X509KeyPair([]byte(i.clientCert), []byte(i.clientKey))
	if err != nil {
		return errors.New("invalid inline PostgreSQL client certificate or key")
	}
	var roots *x509.CertPool
	if i.root != "" {
		roots = x509.NewCertPool()
		if !roots.AppendCertsFromPEM([]byte(i.root)) {
			return errors.New("invalid inline PostgreSQL root certificate")
		}
	}
	apply := func(target *tls.Config) {
		if target != nil {
			target.Certificates = []tls.Certificate{certificate}
			target.RootCAs = roots
		}
	}
	apply(config.TLSConfig)
	for _, fallback := range config.Fallbacks {
		apply(fallback.TLSConfig)
	}
	return nil
}

func openReceiptPostgresDB(dsn string) (*sql.DB, error) {
	connector, err := ReceiptPostgresConnector(dsn)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(connector), nil
}

func openExistingDeviceStore(postgresDSN, basePath string, sqliteBusyTimeout time.Duration, openPostgres func(string) (*sql.DB, error)) (*DeviceStore, error) {
	dialect := "postgres"
	var raw *sql.DB
	var err error
	if postgresDSN != "" {
		raw, err = openPostgres(postgresDSN)
	} else {
		dialect = "sqlite"
		dsn, err := sqliteMigrationDSN(basePath, false, sqliteBusyTimeout)
		if err != nil {
			return nil, err
		}
		raw, err = sql.Open(dialect, strings.Replace(dsn, "&cache=shared&", "&cache=private&", 1))
	}
	if err != nil {
		return nil, err
	}
	raw.SetMaxOpenConns(1)
	devices, err := wrapDeviceStore(raw, dialect, nil)
	if err != nil {
		_ = raw.Close()
	}
	return devices, err
}
