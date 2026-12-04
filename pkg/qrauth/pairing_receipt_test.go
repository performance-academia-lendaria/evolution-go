package qrauth

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/lib/pq"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/types"
)

func TestReceiptPostgresConfigPreservesDefaultsAndRedactsErrors(t *testing.T) {
	t.Setenv("PGHOST", "")
	t.Setenv("PGSSLMODE", "")
	for _, dsn := range []string{
		"postgresql:///fixture", "dbname=fixture", "postgresql:///fixture?sslmode=",
		"dbname=fixture sslmode=''", "dbname=fixture sslmode=", "dbname=fixture sslmode='' application_name=",
	} {
		config, err := receiptPostgresConfig(dsn)
		if err != nil || config.Host != "localhost" || config.TLSConfig == nil {
			t.Fatalf("receipt connector lost the legacy host or TLS default: %v", err)
		}
		for _, fallback := range config.Fallbacks {
			if fallback.TLSConfig == nil {
				t.Fatal("receipt connector can fall back to plaintext")
			}
		}
	}
	config, err := receiptPostgresConfig("host=127.0.0.1 sslmode=disable")
	if err != nil || config.Host != "127.0.0.1" || config.TLSConfig != nil {
		t.Fatalf("receipt connector overrode an explicit setting: %v", err)
	}
	_, err = ReceiptPostgresConnector("postgresql://localhost/fixture?password=synthetic-proof-secret&sslmode=invalid")
	if !errors.Is(err, errReceiptPostgresConfig) || strings.Contains(err.Error(), "synthetic-proof-secret") {
		t.Fatal("receipt connector exposed the supplied authentication URL")
	}
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	root := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, root, root, public, private)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "fixture-ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	params := url.Values{"sslmode": {""}, "sslrootcert": {path}}
	for _, dsn := range []string{"postgresql://localhost/fixture?" + params.Encode(), "dbname=fixture sslrootcert='" + path + "' sslmode='' application_name="} {
		config, err := receiptPostgresConfig(dsn)
		if err != nil || config.TLSConfig == nil || config.TLSConfig.VerifyConnection == nil {
			t.Fatalf("an empty sslmode lost CA verification: %v", err)
		}
		if err := config.TLSConfig.VerifyConnection(tls.ConnectionState{PeerCertificates: []*x509.Certificate{certificate}}); err != nil {
			t.Fatalf("could not verify the synthetic CA: %v", err)
		}
	}
}

func TestReceiptPostgresConfigPreservesSessionOptions(t *testing.T) {
	const inheritedOptions = "-c search_path=auth_fixture -c client_encoding=LATIN1 -c DateStyle=German"
	t.Setenv("PGOPTIONS", inheritedOptions)
	for _, tc := range []struct {
		dsn  string
		want string
	}{
		{"dbname=fixture", inheritedOptions},
		{"postgresql:///fixture", inheritedOptions},
		{"dbname=fixture options='-c search_path=explicit_fixture'", "-c search_path=explicit_fixture"},
		{"postgresql:///fixture?options=", inheritedOptions},
		{"dbname=fixture options=''", ""},
	} {
		config, err := receiptPostgresConfig(tc.dsn)
		if err != nil {
			t.Fatal(err)
		}
		if got := config.RuntimeParams["options"]; got != tc.want {
			t.Errorf("startup options for %q are %q, want %q", tc.dsn, got, tc.want)
		}
		if config.RuntimeParams["client_encoding"] != "UTF8" || config.RuntimeParams["datestyle"] != "ISO, MDY" {
			t.Error("legacy text settings did not take precedence over startup options")
		}
	}
}

func TestReceiptPostgresConfigPreservesMixedCaseSessionSettings(t *testing.T) {
	t.Setenv("PGOPTIONS", "-c search_path=auth_fixture")
	config, err := receiptPostgresConfig(`dbname=fixture options='-c search_path=explicit_fixture' Client_Encoding=LATIN1 DateStyle='ISO, DMY'`)
	if err != nil {
		t.Fatal(err)
	}
	for key, expected := range map[string]string{
		"options":         "-c search_path=explicit_fixture",
		"Client_Encoding": "LATIN1",
		"DateStyle":       "ISO, DMY",
	} {
		if actual := config.RuntimeParams[key]; actual != expected {
			t.Errorf("session setting %s is %q, want %q", key, actual, expected)
		}
	}
	for _, key := range []string{"client_encoding", "datestyle"} {
		if _, duplicated := config.RuntimeParams[key]; duplicated {
			t.Errorf("default duplicated the explicit session setting %s", key)
		}
	}
	config, err = receiptPostgresConfig("postgresql:///fixture?Options=")
	if err != nil {
		t.Fatal(err)
	}
	if _, emptyURLSetting := config.RuntimeParams["Options"]; emptyURLSetting || config.RuntimeParams["options"] != "-c search_path=auth_fixture" {
		t.Fatal("an empty URL setting hid the legacy session options")
	}
}

func TestReceiptPostgresCancelsUnansweredBegin(t *testing.T) {
	peer, err := net.Listen("tcp", "127.0.0.1:0")
	if errors.Is(err, os.ErrPermission) {
		t.Skip("loopback unavailable")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	stop := make(chan struct{})
	var conn *sql.Conn
	defer func() {
		close(stop)
		if conn != nil {
			_ = conn.Close()
		}
	}()
	begin := make(chan error, 1)
	go func() {
		socket, err := peer.Accept()
		if err != nil {
			begin <- err
			return
		}
		defer socket.Close()
		backend := pgproto3.NewBackend(socket, socket)
		if _, err := backend.ReceiveStartupMessage(); err != nil {
			begin <- err
			return
		}
		backend.Send(&pgproto3.AuthenticationOk{})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if err := backend.Flush(); err != nil {
			begin <- err
			return
		}
		message, err := backend.Receive()
		if query, ok := message.(*pgproto3.Query); err == nil && (!ok || !strings.HasPrefix(strings.ToUpper(query.String), "BEGIN")) {
			err = fmt.Errorf("expected BEGIN, received %T", message)
		}
		begin <- err
		<-stop
	}()
	connector, err := ReceiptPostgresConnector(fmt.Sprintf("postgresql://fixture@%s/fixture?sslmode=disable", peer.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	raw := sql.OpenDB(connector)
	defer raw.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	conn, err = raw.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	txCtx, cancelTx := context.WithCancel(ctx)
	defer cancelTx()
	finished := make(chan error, 1)
	go func() {
		tx, err := conn.BeginTx(txCtx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if tx != nil {
			_ = tx.Rollback()
		}
		finished <- err
	}()
	select {
	case err := <-begin:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("the PostgreSQL fixture did not receive BEGIN")
	}
	cancelTx()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation of BEGIN, got %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("the driver remained in BEGIN after cancellation")
	}
}

func TestUnlinkPostgresUsesLegacyInlineTLS(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	root := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, root, root, public, private)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})
	certificate, err := tls.X509KeyPair(certificatePEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	params := url.Values{
		"sslmode": {"require"}, "sslinline": {"true"}, "sslrootcert": {string(certificatePEM)},
		"sslcert": {string(certificatePEM)}, "sslkey": {string(keyPEM)},
	}
	unlink := func(ctx context.Context, dsn string) error {
		devices, err := OpenDeviceStoreForUnlink(ctx, dsn, "")
		if devices != nil {
			_ = devices.Close()
		}
		return err
	}
	for _, path := range []struct {
		name string
		open func(context.Context, string) error
	}{
		{"unlink", unlink},
		{"migration", func(ctx context.Context, dsn string) error {
			db, err := OpenPostgresMigration(ctx, dsn)
			if err != nil {
				return err
			}
			defer db.Close()
			_, err = db.ExecContext(ctx, "SELECT jid FROM whatsmeow_device WHERE false")
			return err
		}},
		{"cutover and revocation", func(ctx context.Context, dsn string) error {
			devices, err := OpenDeviceStoreForRevocation(dsn, "")
			if err != nil {
				return err
			}
			defer devices.Close()
			_, err = devices.db.Exec(ctx, "SELECT jid FROM whatsmeow_device WHERE false")
			return err
		}},
	} {
		t.Run(path.name, func(t *testing.T) {
			params.Set("sslrootcert", string(certificatePEM))
			var databaseErr interface{ SQLState() string }
			if err := checkPostgresTLSFixture(t, certificate, params, path.open); !errors.As(err, &databaseErr) || databaseErr.SQLState() != "42P01" {
				t.Fatalf("the connection did not reach the SDK table check using inline TLS: %v", err)
			}
			params.Set("sslrootcert", "invalid fixture PEM")
			if err := checkPostgresTLSFixture(t, certificate, params, path.open); err == nil ||
				(!strings.Contains(err.Error(), "parse pem in sslrootcert") && !strings.Contains(err.Error(), "invalid inline PostgreSQL root certificate")) {
				t.Fatalf("the connection did not reject the invalid inline CA in require mode: %v", err)
			}
		})
	}

	t.Run("an absent optional client certificate is ignored", func(t *testing.T) {
		params := url.Values{"sslmode": {"require"}, "sslcert": {filepath.Join(t.TempDir(), "unused-client.crt")}}
		err := checkPostgresTLSFixture(t, certificate, params, unlink)
		var databaseErr *pq.Error
		if !errors.As(err, &databaseErr) || databaseErr.Code != "42P01" {
			t.Fatalf("the optional client certificate prevented access to the SDK table: %v", err)
		}
	})
}

func checkPostgresTLSFixture(t *testing.T, certificate tls.Certificate, params url.Values, check func(context.Context, string) error) error {
	t.Helper()
	peer, err := net.Listen("tcp", "127.0.0.1:0")
	if errors.Is(err, os.ErrPermission) {
		t.Skip("loopback unavailable")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	server := make(chan error, 1)
	go func() {
		socket, err := peer.Accept()
		if err != nil {
			server <- err
			return
		}
		defer socket.Close()
		_ = socket.SetDeadline(time.Now().Add(3 * time.Second))
		server <- serveUnlinkTLSFixture(socket, certificate)
	}()
	dsn := (&url.URL{Scheme: "postgresql", User: url.User("fixture"), Host: peer.Addr().String(), Path: "/fixture", RawQuery: params.Encode()}).String()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err = check(ctx, dsn)
	_ = peer.Close()
	<-server
	return err
}

func TestUnlinkPostgresInlineTLSOptions(t *testing.T) {
	t.Setenv("PGSSLMODE", "")
	t.Setenv("PGSSLROOTCERT", "")
	for _, fixture := range []struct {
		dsn             string
		inline          bool
		verifyAuthority bool
	}{
		{dsn: `application_name='unlink sslinline=off' sslmode=prefer`},
		{dsn: `password='sslinline=true' sslmode=prefer`},
		{dsn: `sslinline=false sslinline=true sslrootcert='fixture CA'`, inline: true, verifyAuthority: true},
		{dsn: `sslmode='verify-full'sslinline=true`, inline: true},
		{dsn: `sslinline=true sslmode=require sslrootcert='fixture CA'`, inline: true, verifyAuthority: true},
		{dsn: `postgresql://fixture@localhost/db?sslinline=true&sslrootcert=fixture+CA`, inline: true, verifyAuthority: true},
		{dsn: `postgresql://fixture@localhost/db?sslinline=true&sslmode=verify-full&sslrootcert=fixture+CA`, inline: true},
		{dsn: `sslinline=true sslrootcert='fixture CA' sslmode=disable`, inline: true},
	} {
		t.Run(fixture.dsn, func(t *testing.T) {
			parsed, inline := postgresInlineTLSDSN(fixture.dsn)
			if inline != fixture.inline || strings.HasSuffix(parsed, " sslmode=verify-ca") != fixture.verifyAuthority {
				t.Fatalf("unexpected inline or CA verification settings: inline=%t, verify-ca=%t", inline, strings.HasSuffix(parsed, " sslmode=verify-ca"))
			}
		})
	}
	t.Setenv("PGSSLMODE", "verify-full")
	if normalized, inline := postgresInlineTLSDSN(`sslinline=true sslrootcert='fixture CA'`); !inline || strings.Contains(normalized, "verify-ca") {
		t.Fatal("inline options weakened verification inherited from the environment")
	}
}

func TestReceiptPostgresPreservesEscapedInlineTLSConnectionOptions(t *testing.T) {
	config, err := receiptPostgresConfig(`host=127.0.0.1 sslmode=disable sslinline=true password=two\ words application_name='client\'s \\ label' user=fixture` + "\vdbname=qr_fixture")
	if err != nil {
		t.Fatal(err)
	}
	if config.Password != "two words" || config.RuntimeParams["application_name"] != `client's \ label` ||
		config.User != "fixture" || config.Database != "qr_fixture" {
		t.Fatal("the inline TLS connector changed an escaped PostgreSQL connection parameter")
	}
}

func serveUnlinkTLSFixture(socket net.Conn, certificate tls.Certificate) error {
	backend := pgproto3.NewBackend(socket, socket)
	message, err := backend.ReceiveStartupMessage()
	if err != nil {
		return err
	}
	if _, ok := message.(*pgproto3.SSLRequest); !ok {
		return fmt.Errorf("expected SSL request, received %T", message)
	}
	if _, err := socket.Write([]byte{'S'}); err != nil {
		return err
	}
	tlsSocket := tls.Server(socket, &tls.Config{Certificates: []tls.Certificate{certificate}})
	backend = pgproto3.NewBackend(tlsSocket, tlsSocket)
	if _, err := backend.ReceiveStartupMessage(); err != nil {
		return err
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := backend.Flush(); err != nil {
		return err
	}
	message, err = backend.Receive()
	if err != nil {
		return err
	}
	query, ok := message.(*pgproto3.Query)
	if !ok || query.String != "SELECT jid FROM whatsmeow_device WHERE false" {
		return fmt.Errorf("expected the SDK table check, received %T", message)
	}
	backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "42P01", Message: "fixture has no SDK tables"})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	return backend.Flush()
}

func TestReceiptIdentityRequiresCompleteSQLiteSchema(t *testing.T) {
	ctx := t.Context()
	raw := openTestSQLite(t)
	devices, err := NewDeviceStore(ctx, raw, "sqlite", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, raw, "sqlite"); err != nil {
		t.Fatal(err)
	}
	identity := Identity{StoreID: uuid.New(), Generation: uuid.New()}
	if _, err := raw.ExecContext(ctx, "INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)", identity.StoreID, identity.Generation); err != nil {
		t.Fatal(err)
	}
	if found, err := devices.Identity(ctx); err != nil || found != identity {
		t.Fatalf("complete auth schema was not authorized: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "ALTER TABLE whatsmeow_device RENAME TO old_sdk_device"); err != nil {
		t.Fatal(err)
	}
	if _, err := devices.Identity(ctx); !errors.Is(err, ErrPairingProof) {
		t.Fatalf("auth identity accepted a missing SDK device table: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "ALTER TABLE old_sdk_device RENAME TO whatsmeow_device"); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, "ALTER TABLE qr_auth_pairing_attempts RENAME TO old_pairing_attempts"); err != nil {
		t.Fatal(err)
	}
	if _, err := devices.Identity(ctx); !errors.Is(err, ErrPairingProof) {
		t.Fatalf("auth identity accepted a missing receipt table: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "CREATE TABLE qr_auth_pairing_attempts (attempt_id TEXT PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if _, err := devices.Identity(ctx); !errors.Is(err, ErrPairingProof) {
		t.Fatalf("auth identity accepted a partial receipt table: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "ALTER TABLE qr_auth_pairing_attempts RENAME TO partial_pairing_attempts"); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, `CREATE TABLE qr_auth_pairing_attempts (
		attempt_id TEXT, generation TEXT, jid TEXT, credential_fingerprint TEXT, status TEXT
	)`); err != nil {
		t.Fatal(err)
	}
	if _, err := devices.Identity(ctx); !errors.Is(err, ErrPairingProof) {
		t.Fatalf("auth identity accepted a receipt table without unique attempts: %v", err)
	}
}

func TestSQLiteReceiptWriteReturnsWhileLegacyWriterHoldsTheLock(t *testing.T) {
	ctx := t.Context()
	base := t.TempDir()
	if err := os.Mkdir(filepath.Join(base, "dbdata"), 0o700); err != nil {
		t.Fatal(err)
	}
	_, legacyDSN := DeviceStoreConnection("", base)
	legacy, err := sql.Open("sqlite", legacyDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	if _, err := NewDeviceStore(ctx, legacy, "sqlite", nil); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, legacy, "sqlite"); err != nil {
		t.Fatal(err)
	}
	identity := Identity{StoreID: uuid.New(), Generation: uuid.New()}
	if _, err := legacy.ExecContext(ctx, "INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)", identity.StoreID, identity.Generation); err != nil {
		t.Fatal(err)
	}
	receipt, err := sql.Open("sqlite", ReceiptSQLiteStoreDSN(base))
	if err != nil {
		t.Fatal(err)
	}
	defer receipt.Close()
	receipt.SetMaxOpenConns(1)
	devices, err := NewDeviceStore(ctx, receipt, "sqlite", nil)
	if err != nil {
		t.Fatal(err)
	}
	reserved := PairingAttempt{
		ID: uuid.New(), Identity: identity,
		JID: types.JID{User: "15551239999", Device: 47, Server: types.DefaultUserServer}, Fingerprint: "fixture",
	}
	if err := devices.ReservePairing(ctx, reserved); err != nil {
		t.Fatal(err)
	}
	var busyTimeout int
	if err := receipt.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil || busyTimeout != 5000 {
		t.Fatalf("receipt write changed the wait policy for routine SDK writes: %d, %v", busyTimeout, err)
	}
	writer, err := legacy.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = generation"); err != nil {
		t.Fatal(err)
	}
	callCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- devices.ReservePairing(callCtx, PairingAttempt{
			ID: uuid.New(), Identity: identity,
			JID: types.JID{User: "15551239999", Device: 47, Server: types.DefaultUserServer}, Fingerprint: "fixture",
		})
	}()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("receipt wrote without waiting for the database lock")
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("receipt write remained blocked after its deadline")
	}
	cleanupCtx, cleanupCancel := context.WithTimeout(ctx, time.Second)
	defer cleanupCancel()
	go func() { result <- devices.AbandonPairing(cleanupCtx, reserved) }()
	select {
	case err := <-result:
		t.Fatalf("cleanup gave up before the SQLite writer finished: %v", err)
	case <-time.After(40 * time.Millisecond):
	}
	if err := writer.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatalf("cleanup did not retry after the SQLite writer released its lock: %v", err)
	}
	var status string
	if err := receipt.QueryRowContext(ctx, "SELECT status FROM qr_auth_pairing_attempts WHERE attempt_id = $1", reserved.ID).Scan(&status); err != nil || status != "abandoned" {
		t.Fatalf("cleanup did not persist its outcome: %q, %v", status, err)
	}
}

func TestPairingCommitFailureDiscardsSQLiteConnection(t *testing.T) {
	ctx := t.Context()
	dsn := "file:" + filepath.Join(t.TempDir(), "rollback-journal.db") + "?_pragma=foreign_keys(1)"
	raw, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	raw.SetMaxOpenConns(1)
	devices, err := NewDeviceStore(ctx, raw, "sqlite", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, raw, "sqlite"); err != nil {
		t.Fatal(err)
	}
	identity := Identity{StoreID: uuid.New(), Generation: uuid.New()}
	if _, err := raw.ExecContext(ctx, "INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)", identity.StoreID, identity.Generation); err != nil {
		t.Fatal(err)
	}
	device := devices.NewDevice()
	jid := types.JID{User: "15551239999", Device: 47, Server: types.DefaultUserServer}
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	attempt := PairingAttempt{ID: uuid.New(), Identity: identity, JID: jid, Fingerprint: Fingerprint(device)}
	if _, err := raw.ExecContext(ctx, "INSERT INTO qr_auth_pairing_attempts VALUES ($1, $2, $3, $4, 'reserved')",
		attempt.ID, identity.Generation, jid.String(), attempt.Fingerprint); err != nil {
		t.Fatal(err)
	}
	reader, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	read, err := reader.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	var count int
	if err := read.QueryRowContext(ctx, "SELECT count(*) FROM whatsmeow_device").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if err := devices.SavePairing(ctx, attempt, device); !errors.Is(err, dbutil.ErrTxnCommit) ||
		!errors.Is(err, ErrPairingRolledBack) || errors.Is(err, ErrPairingCommitUncertain) {
		t.Fatalf("expected a blocked SQLite COMMIT with a known rollback: %v", err)
	}
	if err := read.Rollback(); err != nil {
		t.Fatal(err)
	}
	if found, err := devices.GetDevice(ctx, jid); found != nil || err != nil {
		t.Fatalf("the pool returned an uncommitted SDK credential: %v", err)
	}
	var status string
	if err := raw.QueryRowContext(ctx, "SELECT status FROM qr_auth_pairing_attempts WHERE attempt_id = $1", attempt.ID).Scan(&status); err != nil || status != "reserved" {
		t.Fatalf("the pool returned an uncommitted receipt: status=%q, err=%v", status, err)
	}
	for _, statement := range []string{
		"CREATE TABLE fixture_parent (id integer PRIMARY KEY)",
		"CREATE TABLE fixture_child (id integer REFERENCES fixture_parent(id) DEFERRABLE INITIALLY DEFERRED)",
		`CREATE TRIGGER reject_receipt_commit AFTER UPDATE ON qr_auth_pairing_attempts
			WHEN NEW.status = 'committed' BEGIN INSERT INTO fixture_child VALUES (1); END`,
	} {
		if _, err := raw.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if err := devices.SavePairing(ctx, attempt, device); !errors.Is(err, dbutil.ErrTxnCommit) ||
		!errors.Is(err, ErrPairingRolledBack) || errors.Is(err, ErrPairingCommitUncertain) {
		t.Fatalf("expected definitive rejection by the deferred constraint: %v", err)
	}
	if err := devices.AbandonPairing(ctx, attempt); err != nil {
		t.Fatalf("could not abandon the definitively rolled-back attempt: %v", err)
	}
}

func TestPairingReceiptFailureRollsBackSDKCredential(t *testing.T) {
	ctx := t.Context()
	raw := openTestSQLite(t)
	devices, err := NewDeviceStore(ctx, raw, "sqlite", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, raw, "sqlite"); err != nil {
		t.Fatal(err)
	}
	identity := Identity{StoreID: uuid.New(), Generation: uuid.New()}
	if _, err := raw.ExecContext(ctx, "INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)", identity.StoreID, identity.Generation); err != nil {
		t.Fatal(err)
	}
	newDevice := devices.NewDevice()
	jid := types.JID{User: "15551239999", Device: 42, Server: types.DefaultUserServer}
	newDevice.ID = &jid
	newDevice.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	attempt := PairingAttempt{ID: uuid.New(), Identity: identity, JID: jid, Fingerprint: Fingerprint(newDevice)}
	if err := devices.ReservePairing(ctx, attempt); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, `CREATE TRIGGER reject_pairing_receipt BEFORE UPDATE ON qr_auth_pairing_attempts
		WHEN NEW.status = 'committed' BEGIN SELECT RAISE(FAIL, 'fixture prohibits the receipt update'); END`); err != nil {
		t.Fatal(err)
	}
	if err := devices.SavePairing(ctx, attempt, newDevice); err == nil {
		t.Fatal("credential and receipt appeared to commit despite the receipt failure")
	}
	if device, err := devices.GetDevice(ctx, jid); device != nil || err != nil {
		t.Fatalf("SDK credential survived rollback: %v", err)
	}
	var status string
	if err := raw.QueryRowContext(ctx, "SELECT status FROM qr_auth_pairing_attempts WHERE attempt_id = $1", attempt.ID).Scan(&status); err != nil || status != "reserved" {
		t.Fatalf("committed receipt survived rollback: status=%q, err=%v", status, err)
	}
	if _, err := raw.ExecContext(ctx, "DROP TRIGGER reject_pairing_receipt"); err != nil {
		t.Fatal(err)
	}
	snapshotPath := filepath.Join(t.TempDir(), "before-commit.db")
	if _, err := raw.ExecContext(ctx, "VACUUM INTO $1", snapshotPath); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := devices.SavePairing(ctx, attempt, newDevice); err != nil {
			t.Fatal(err)
		}
	}
	unknown := attempt
	unknown.ID = uuid.New()
	if device, err := devices.RecoverPairing(ctx, unknown); device != nil || !errors.Is(err, ErrPairingProof) {
		t.Fatalf("an existing credential without the exact receipt was recovered: %v", err)
	}
	if device, err := devices.RecoverPairing(ctx, attempt); err != nil || Fingerprint(device) != attempt.Fingerprint {
		t.Fatalf("could not recover the committed SDK credential: %v", err)
	}
	t.Run("SDK updates the local LID on login", func(t *testing.T) {
		newDevice.LID = types.JID{User: "123456", Device: jid.Device, Server: types.HiddenUserServer}
		if err := devices.UpdatePairedDevice(ctx, attempt, newDevice); err != nil {
			t.Fatal(err)
		}
		if restored, err := devices.RecoverPairing(ctx, attempt); err != nil || restored.GetLID() != newDevice.LID {
			t.Fatalf("the first-write receipt did not survive a change to the current LID: %v", err)
		}
	})
	t.Run("restored reservation is not proof of absence", func(t *testing.T) {
		ctx := t.Context()
		snapshotDB, err := sql.Open("sqlite", "file:"+snapshotPath+"?_pragma=foreign_keys(1)")
		if err != nil {
			t.Fatal(err)
		}
		defer snapshotDB.Close()
		snapshot, err := NewDeviceStore(ctx, snapshotDB, "sqlite", nil)
		if err != nil {
			t.Fatal(err)
		}
		if stored, err := snapshot.Identity(ctx); err != nil || stored != identity {
			t.Fatalf("fixture did not preserve the store UUID and generation: %v", err)
		}
		if status, err := snapshot.receiptStatus(ctx, attempt); err != nil || status != "reserved" {
			t.Fatalf("fixture did not preserve the same reserved receipt: %v", err)
		}
		if device, err := snapshot.GetDevice(ctx, jid); err != nil || device != nil {
			t.Fatalf("fixture is not a snapshot taken before the SDK write committed: %v", err)
		}
		if device, err := snapshot.RecoverPairing(ctx, attempt); device != nil || !errors.Is(err, ErrPairingProof) {
			t.Fatalf("recovery treated an old snapshot as a final outcome: %v", err)
		}
		t.Log("the original store has the committed device while its snapshot still has the same identity and a reserved receipt")
	})
}
