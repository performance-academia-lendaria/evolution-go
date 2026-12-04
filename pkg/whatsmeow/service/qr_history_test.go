package whatsmeow_service

import (
	"bytes"
	"compress/zlib"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

const historyFixtureJID = "15551234007:42@s.whatsapp.net"

func TestQRHistoryRechecksWithoutLocalWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		client := &MyClient{run: &clientRun{receiptSession: &receiptSession{}}}
		checks := make(chan struct{}, 2)
		go client.consumeReceiptHistory(ctx, nil, func(context.Context) (*qrauth.HistoryJob, time.Time, func(), error) {
			checks <- struct{}{}
			return nil, time.Time{}, nil, nil
		})
		<-checks
		time.Sleep(historyIdleRecheck)
		synctest.Wait()
		select {
		case <-checks:
		default:
			t.Fatal("idle history worker missed the scheduled durable queue check")
		}
	})
}

type historyFixtureRepository struct {
	instance_repository.InstanceRepository
	instance          *instance_model.Instance
	readInstance      func() *instance_model.Instance
	historyFence      *atomic.Bool
	afterHistoryCheck func() error
}

func (r historyFixtureRepository) GetInstanceByIDContext(context.Context, string) (*instance_model.Instance, error) {
	if r.readInstance != nil {
		return r.readInstance(), nil
	}
	return r.instance, nil
}

func (r historyFixtureRepository) WithQRActiveHistory(ctx context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
	if r.historyFence != nil {
		r.historyFence.Store(true)
		defer r.historyFence.Store(false)
	}
	current, err := r.GetInstanceByIDContext(ctx, expected.Id)
	if err != nil {
		return err
	}
	if err := read(current); err != nil {
		return err
	}
	if r.afterHistoryCheck != nil {
		return r.afterHistoryCheck()
	}
	return nil
}

type historyFixtureSocket struct {
	*whatsmeow.Client
	failDownload bool
	receiptErr   error
	downloads    int
}

func (s *historyFixtureSocket) DownloadHistorySync(ctx context.Context, notification *waE2E.HistorySyncNotification, synchronous bool) (*waHistorySync.HistorySync, error) {
	s.downloads++
	if s.failDownload {
		return nil, errors.New("fixture media service unavailable")
	}
	return s.Client.DownloadHistorySync(ctx, notification, synchronous)
}

func (s *historyFixtureSocket) SendProtocolMessageReceipt(context.Context, types.MessageID, types.ReceiptType) error {
	return s.receiptErr
}

func receiptHistoryMessage(t *testing.T, messageID string) *events.Message {
	t.Helper()
	payload, err := proto.Marshal(&waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum()})
	if err != nil {
		t.Fatal(err)
	}
	var compressed bytes.Buffer
	zip := zlib.NewWriter(&compressed)
	if _, err := zip.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := zip.Close(); err != nil {
		t.Fatal(err)
	}
	message := &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type: waE2E.ProtocolMessage_HISTORY_SYNC_NOTIFICATION.Enum(),
		HistorySyncNotification: &waE2E.HistorySyncNotification{
			SyncType:                          waE2E.HistorySyncType_INITIAL_BOOTSTRAP.Enum(),
			InitialHistBootstrapInlinePayload: compressed.Bytes(),
		},
	}}
	return &events.Message{Info: types.MessageInfo{
		ID: messageID, MessageSource: types.MessageSource{IsFromMe: true},
	}, RawMessage: message, Message: message}
}

func historyFixtureClient(t *testing.T, devices *qrauth.DeviceStore, instanceID uuid.UUID, webhook string) *MyClient {
	t.Helper()
	jid, _ := types.ParseJID(historyFixtureJID)
	device, err := devices.GetDevice(t.Context(), jid)
	if err != nil || device == nil {
		t.Fatalf("fixture credential unavailable: %v", err)
	}
	identity, err := devices.Identity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	proof := qrauth.PairingAttempt{Identity: identity, JID: jid, Fingerprint: qrauth.Fingerprint(device)}
	instance := &instance_model.Instance{
		Id: instanceID.String(), ClientName: receiptTestOwner, Jid: jid.String(), Events: "HISTORY_SYNC", Webhook: webhook,
		QRAuthStoreID: &proof.StoreID, QRAuthGeneration: &proof.Generation, QRCredentialFingerprint: &proof.Fingerprint,
	}
	cfg := &config.Config{ClientName: receiptTestOwner, LogDirectory: t.TempDir()}
	log := logger_wrapper.NewLoggerManager(cfg)
	service := &whatsmeowService{config: cfg, loggerWrapper: log, webhookProducer: webhook_producer.NewWebhookProducer("", log)}
	run := &clientRun{ctx: t.Context(), writes: &instanceWrites{}, receiptSession: &receiptSession{
		ready: make(chan struct{}), historyProof: proof, history: devices.HistoryQueue(instanceID, proof), historyWake: make(chan struct{}, 1),
	}}
	run.pairedJID.Store(&instance.Jid)
	close(run.receiptSession.ready)
	return &MyClient{service: service, run: run, userID: instance.Id, config: cfg, loggerWrapper: log,
		WAClient: whatsmeow.NewClient(device, nil), instanceRepository: historyFixtureRepository{instance: instance}}
}

func retryWithSQLiteWriter(t *testing.T, ctx context.Context, raw *sql.DB, operation func() error) {
	t.Helper()
	writer, err := raw.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin competing writer: %v", err)
	}
	defer writer.Rollback()
	if _, err := writer.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = generation"); err != nil {
		t.Fatalf("hold competing writer lock: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- operation() }()
	select {
	case err := <-done:
		t.Fatalf("operation returned while a SQLite writer held the lock: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	// The fixture only reserves the writer lock, with no data to commit.
	if err := writer.Rollback(); err != nil {
		t.Fatalf("release competing writer lock: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("operation did not recover from contention: %v", err)
	}
}

func testHistoryRuntimePermissions(t *testing.T, raw *sql.DB, devices *qrauth.DeviceStore, device *store.Device, schema string) {
	t.Helper()
	ctx := t.Context()
	raw.SetMaxOpenConns(1)
	defer raw.SetMaxOpenConns(0)
	role := pgx.Identifier{"qr_history_reader_" + uuid.NewString()[:8]}.Sanitize()
	exec := func(statement string) {
		t.Helper()
		if _, err := raw.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	exec("CREATE ROLE " + role + " NOLOGIN")
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		for _, statement := range []string{"RESET ROLE", "DROP OWNED BY " + role, "DROP ROLE " + role} {
			if _, err := raw.ExecContext(cleanup, statement); err != nil {
				t.Error(err)
			}
		}
	}()
	exec("GRANT USAGE ON SCHEMA " + pgx.Identifier{schema}.Sanitize() + " TO " + role)
	exec("GRANT SELECT, DELETE ON whatsmeow_device TO " + role)
	exec("SET ROLE " + role)
	legacy := confirmedLogoutStore{DeviceContainer: devices, beforeDelete: func(context.Context, *store.Device) (func(context.Context), error) { return nil, nil }}
	if err := legacy.DeleteDevice(ctx, device); err != nil {
		t.Fatalf("legacy logout required access to the history table: %v", err)
	}
	exec("RESET ROLE")
	if saved, err := devices.GetDevice(ctx, device.GetJID()); err != nil || saved != nil {
		t.Fatalf("legacy logout did not delete the SDK credential: %v", err)
	}
	if err := device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	exec("GRANT SELECT ON qr_auth_history_notifications TO " + role)
	exec("SET ROLE " + role)
	var count int
	if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM qr_auth_history_notifications").Scan(&count); err != nil {
		t.Fatalf("the test role must be able to read the history queue: %v", err)
	}
	for _, privilege := range []string{"INSERT", "UPDATE", "DELETE"} {
		var permission *pgconn.PgError
		if err := devices.HistoryQueueReady(ctx); !errors.As(err, &permission) || permission.Code != "42501" {
			t.Fatalf("history preflight allowed a role without %s permission: %v", privilege, err)
		}
		exec("RESET ROLE")
		exec("GRANT " + privilege + " ON qr_auth_history_notifications TO " + role)
		exec("SET ROLE " + role)
	}
	if err := devices.HistoryQueueReady(ctx); err == nil {
		t.Fatal("history preflight allowed a role without access to the auth revocation outbox")
	}
	exec("RESET ROLE")
	exec("GRANT SELECT, INSERT ON qr_auth_history_revocation_outbox TO " + role)
	exec("GRANT UPDATE (reconciled_at, retry_at, claim_id) ON qr_auth_history_revocation_outbox TO " + role)
	exec("SET ROLE " + role)
	var permission *pgconn.PgError
	if err := devices.HistoryQueueReady(ctx); !errors.As(err, &permission) || permission.Code != "42501" {
		t.Fatalf("history preflight allowed an outbox writer without OnConnect update permission: %v", err)
	}
	exec("RESET ROLE")
	exec("GRANT UPDATE (on_connect) ON qr_auth_history_revocation_outbox TO " + role)
	exec("SET ROLE " + role)
	if err := devices.HistoryQueueReady(ctx); err != nil {
		t.Fatalf("history preflight rejected the runtime grants: %v", err)
	}
	exec("RESET ROLE")
	exec("GRANT SELECT ON qr_auth_store_identity TO " + role)
	exec("SET ROLE " + role)
	if err := devices.CheckPairingReceiptSchema(ctx); !errors.As(err, &permission) || permission.Code != "42501" {
		t.Fatalf("receipt preflight allowed a role unable to acquire the identity row lock: %v", err)
	}
	exec("RESET ROLE")
	exec("GRANT UPDATE (generation) ON qr_auth_store_identity TO " + role)
	exec("SET ROLE " + role)
	if err := devices.CheckPairingReceiptSchema(ctx); !errors.As(err, &permission) || permission.Code != "42501" {
		t.Fatalf("receipt preflight allowed a role unable to read pairing receipts: %v", err)
	}
	exec("RESET ROLE")
	exec("GRANT SELECT ON qr_auth_pairing_attempts TO " + role)
	exec("SET ROLE " + role)
	if err := devices.CheckPairingReceiptSchema(ctx); !errors.As(err, &permission) || permission.Code != "42501" {
		t.Fatalf("receipt preflight allowed a role unable to update the status of a pending rollback: %v", err)
	}
	exec("RESET ROLE")
	exec("GRANT UPDATE (status) ON qr_auth_pairing_attempts TO " + role)
	exec("SET ROLE " + role)
	if err := devices.CheckPairingReceiptSchema(ctx); err != nil {
		t.Fatalf("receipt preflight rejected the identity lock, receipt and status grants: %v", err)
	}
	exec("RESET ROLE")
	exec("ALTER TABLE qr_auth_history_revocation_outbox ALTER COLUMN on_connect TYPE text USING on_connect::text")
	if err := devices.HistoryQueueReady(ctx); err == nil {
		t.Error("history preflight allowed an incompatible OnConnect type")
	}
	exec("ALTER TABLE qr_auth_history_revocation_outbox ALTER COLUMN on_connect TYPE boolean USING on_connect::boolean")
}

func testLegacyUnlinkUsesCallerDeadline(t *testing.T, raw *sql.DB, devices *qrauth.DeviceStore, device *store.Device) {
	t.Helper()
	ctx := t.Context()
	writer, err := raw.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.ExecContext(ctx, "UPDATE whatsmeow_device SET push_name = 'fixture-updated' WHERE jid = $1", device.GetJID().String()); err != nil {
		t.Fatal(err)
	}
	worker, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- devices.DeleteDevice(worker, device) }()
	select {
	case err := <-done:
		t.Fatalf("background unlink discarded the caller's deadline: %v", err)
	case <-time.After(2200 * time.Millisecond):
	}
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("background unlink did not retry after a concurrent commit: %v", err)
	}
	if saved, err := devices.GetDevice(ctx, device.GetJID()); err != nil || saved != nil {
		t.Fatalf("the background unlink did not delete the credential: %v", err)
	}
	if err := device.Save(ctx); err != nil {
		t.Fatal(err)
	}
}

func saveHistoryTestDevice(t *testing.T, device *store.Device) {
	t.Helper()
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestQRHistoryRecoversAfterAcknowledging(t *testing.T) {
	if dialect := os.Getenv("EVOLUTION_QR_HISTORY_CHILD"); dialect != "" {
		_, devices, _ := openReceiptFixtureStore(t, dialect, os.Getenv("EVOLUTION_QR_HISTORY_DIR"), os.Getenv("EVOLUTION_QR_HISTORY_SCHEMA"), false)
		client := historyFixtureClient(t, devices, uuid.MustParse(os.Getenv("EVOLUTION_QR_HISTORY_INSTANCE")), "")
		for index := range 24 {
			event := receiptHistoryMessage(t, fmt.Sprintf("history-%02d", index))
			if !client.handleReceiptEvent(event) {
				t.Fatalf("the SDK could not acknowledge notification %d on first delivery", index)
			}
		}
		// Nothing has started the download worker. Exit without running
		// deferred cleanup to simulate the process stopping after ACK.
		os.Exit(0)
	}
	for _, dialect := range []string{"sqlite", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			ctx := t.Context()
			dir, schema, id := t.TempDir(), "qr_history_"+uuid.NewString()[:8], uuid.New()
			raw, devices, loseCommit := openReceiptFixtureStore(t, dialect, dir, schema, true)
			if err := qrauth.Migrate(ctx, raw, dialect); err != nil {
				t.Fatal(err)
			}
			if err := devices.HistoryQueueReady(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := raw.ExecContext(ctx, "ALTER TABLE qr_auth_history_notifications RENAME TO fixture_history_with_key"); err != nil {
				t.Fatal(err)
			}
			if _, err := raw.ExecContext(ctx, "CREATE TABLE qr_auth_history_notifications AS SELECT * FROM fixture_history_with_key WHERE 1 = 0"); err != nil {
				t.Fatal(err)
			}
			if err := devices.HistoryQueueReady(ctx); err == nil {
				t.Fatal("history preflight accepted a table with no conflict key")
			}
			if _, err := raw.ExecContext(ctx, "DROP TABLE qr_auth_history_notifications"); err != nil {
				t.Fatal(err)
			}
			if _, err := raw.ExecContext(ctx, "ALTER TABLE fixture_history_with_key RENAME TO qr_auth_history_notifications"); err != nil {
				t.Fatal(err)
			}

			if _, err := raw.ExecContext(ctx, "INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)", uuid.New(), uuid.New()); err != nil {
				t.Fatal(err)
			}
			jid, _ := types.ParseJID(historyFixtureJID)
			device := devices.NewDevice()
			device.ID = &jid
			saveHistoryTestDevice(t, device)
			obsolete := devices.NewDevice()
			obsolete.ID = &jid
			if err := devices.DeleteDevice(ctx, obsolete); !errors.Is(err, qrauth.ErrPairingProof) {
				t.Fatalf("legacy logout deleted a replacement credential with the same JID: %v", err)
			}
			if dialect == "postgres" {
				testHistoryRuntimePermissions(t, raw, devices, device, schema)
				testLegacyUnlinkUsesCallerDeadline(t, raw, devices, device)
			} else {
				retryWithSQLiteWriter(t, ctx, raw, func() error { return devices.DeleteDevice(ctx, device) })
				if err := device.Save(ctx); err != nil {
					t.Fatal(err)
				}
			}
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			child := exec.CommandContext(ctx, exe, "-test.run=^TestQRHistoryRecoversAfterAcknowledging$")
			child.Env = append(os.Environ(), "EVOLUTION_QR_HISTORY_CHILD="+dialect, "EVOLUTION_QR_HISTORY_DIR="+dir,
				"EVOLUTION_QR_HISTORY_SCHEMA="+schema, "EVOLUTION_QR_HISTORY_INSTANCE="+id.String())
			if logs, err := child.CombinedOutput(); err != nil {
				t.Fatalf("history callback subprocess failed: %v\n%s", err, logs)
			}
			if err := qrauth.Migrate(ctx, raw, dialect); err != nil {
				t.Fatal(err)
			}

			var requests atomic.Int32
			var fence atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if !fence.Load() {
					t.Error("history delivery started outside the revocation fence")
				}
				var event struct {
					Event                 string
					HistoryNotificationID string `json:"historyNotificationId"`
				}
				if err := json.NewDecoder(req.Body).Decode(&event); err != nil || event.Event != "HistorySync" ||
					req.Header.Get("Idempotency-Key") != id.String()+":"+event.HistoryNotificationID {
					t.Error("history dispatch lost its event or stable idempotency key")
				}
				if requests.Add(1) == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			}))
			defer server.Close()
			client := historyFixtureClient(t, devices, id, server.URL)
			repository := client.instanceRepository.(historyFixtureRepository)
			repository.historyFence = &fence
			client.instanceRepository = repository
			queue := client.run.receiptSession.history
			event := receiptHistoryMessage(t, "history-00")
			client.run.writes.historyRoutes.Lock()
			accepted := client.handleReceiptEvent(event)
			client.run.writes.historyRoutes.Unlock()
			if !accepted {
				t.Fatal("a routing settings update blocked acknowledgement of a retained notification")
			}
			if dialect == "postgres" {
				loseCommit.Store(true)
				event := receiptHistoryMessage(t, "history-24")
				if client.handleReceiptEvent(event) || !client.handleReceiptEvent(event) {
					t.Fatal("the lost commit response did not require safe replay")
				}
			} else {
				contendedEvent := receiptHistoryMessage(t, "history-24")
				retryWithSQLiteWriter(t, ctx, raw, func() error {
					if !client.handleReceiptEvent(contendedEvent) {
						return errors.New("SQLite contention exhausted the ACK before its deadline")
					}
					return nil
				})
			}
			otherInstance := historyFixtureClient(t, devices, uuid.New(), "")
			if job, _, err := otherInstance.run.receiptSession.history.Claim(ctx, time.Now(), time.Minute); err != nil || job != nil {
				t.Fatalf("another instance obtained a history notification: %v", err)
			}
			socket := &historyFixtureSocket{Client: client.WAClient, failDownload: true}
			claim := func() *qrauth.HistoryJob {
				t.Helper()
				job, _, err := queue.Claim(ctx, time.Now(), time.Minute)
				if err != nil || job == nil {
					t.Fatalf("could not recover a retained notification: %v", err)
				}
				return job
			}
			consume := func(count int, state string) {
				t.Helper()
				for range count {
					job := claim()
					if job.State != state {
						t.Fatalf("expected %s, got %s", state, job.State)
					}
					if err := client.processReceiptHistory(ctx, socket, job, true); err != nil {
						t.Fatal(err)
					}
				}
			}
			const total = 25
			// The enqueue and transition clocks are millisecond precision.
			time.Sleep(2 * time.Millisecond)
			job := claim()
			if err := client.processReceiptHistory(ctx, socket, job, true); err == nil || requests.Load() != 0 {
				t.Fatal("history was delivered despite a media download error")
			}
			socket.failDownload = false
			if err := client.processReceiptHistory(ctx, socket, job, true); err != nil {
				t.Fatalf("could not persist the downloaded chunk: %v", err)
			}
			consume(total-1, qrauth.HistoryPending)
			job = claim()
			if job.State != qrauth.HistoryReady {
				t.Fatalf("did not resume from the cached payload: %s", job.State)
			}
			if dialect == "sqlite" {
				retryWithSQLiteWriter(t, ctx, raw, func() error {
					return queue.SaveDeliveryProgress(ctx, job, `{"fixture-confirmed":{}}`)
				})
				if err := queue.Retry(ctx, job, time.UnixMilli(0)); err != nil {
					t.Fatal(err)
				}
				job = claim()
				if job.ConfirmedDestinations != `{"fixture-confirmed":{}}` {
					t.Fatal("the confirmation was not retained after SQLite contention")
				}
			}
			original := client.instanceRepository.(historyFixtureRepository)
			before := *original.instance
			before.Webhook = ""
			reads := 0
			client.instanceRepository = historyFixtureRepository{readInstance: func() *instance_model.Instance {
				reads++
				if reads == 1 {
					return &before
				}
				return original.instance
			}}
			if err := client.processReceiptHistory(ctx, socket, job, true); !errors.Is(err, ErrQRPairingPending) || requests.Load() != 0 {
				t.Fatalf("history was cleared while a new destination was being enabled: %v", err)
			}
			client.instanceRepository = original

			downloads := socket.downloads
			socket.failDownload = true
			if err := client.processReceiptHistory(ctx, socket, job, true); err == nil || requests.Load() != 1 {
				t.Fatal("history was completed despite the webhook error")
			}
			if err := client.processReceiptHistory(ctx, socket, job, true); err != nil || requests.Load() != 2 || socket.downloads != downloads {
				t.Fatalf("publisher retry downloaded the same chunk again or failed: %v", err)
			}
			consume(total-1, qrauth.HistoryReady)
			job = claim()
			socket.receiptErr = errors.New("fixture history receipt interrupted")
			if err := client.processReceiptHistory(ctx, socket, job, true); !errors.Is(err, socket.receiptErr) {
				t.Fatalf("could not reach the retained history receipt step: %v", err)
			}
			if err := queue.Retry(ctx, job, time.UnixMilli(0)); err != nil {
				t.Fatal(err)
			}
			next := claim()
			if next.MessageID != job.MessageID || next.Payload != nil || next.Failures != 1 {
				t.Fatal("retry lost the accepted event state")
			}
			if err := queue.Complete(ctx, job); !errors.Is(err, qrauth.ErrHistoryClaim) {
				t.Fatalf("old worker could complete a reclaimed job: %v", err)
			}
			socket.receiptErr = nil
			if err := client.processReceiptHistory(ctx, socket, next, true); err != nil || requests.Load() != int32(total+1) {
				t.Fatalf("retry re-published an accepted history chunk or failed: %v", err)
			}
			consume(total-1, qrauth.HistoryReceiptPending)
			if job, due, err := queue.Claim(ctx, time.Now(), time.Minute); err != nil || job != nil || !due.IsZero() {
				t.Fatalf("finished queue retained an extra job: %v", err)
			}
			if !client.handleReceiptEvent(event) || requests.Load() != int32(total+1) {
				t.Fatal("a completed notification did not remain deduplicated")
			}
			if !client.handleReceiptEvent(receiptHistoryMessage(t, "pending-during-unlink")) {
				t.Fatal("could not stage pending data for verified deletion")
			}
			older := claim()
			if err := queue.Retry(ctx, older, time.Now().Add(-time.Second)); err != nil {
				t.Fatal(err)
			}
			if !client.handleReceiptEvent(receiptHistoryMessage(t, "newer-during-unlink")) {
				t.Fatal("could not stage another notification")
			}
			if retry := claim(); retry.MessageID != older.MessageID {
				t.Fatal("a newer item overtook an overdue retry")
			}
			if !otherInstance.handleReceiptEvent(receiptHistoryMessage(t, "separate-scope")) {
				t.Fatal("could not stage a separate queue to verify scoped revocation")
			}
			if err := queue.PurgeRevoked(ctx); err != nil {
				t.Fatal(err)
			}
			if err := queue.PurgeRevoked(ctx); err != nil {
				t.Fatalf("repeated confirmed revocation did not remain idempotent: %v", err)
			}
			var pending int
			if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM qr_auth_history_notifications").Scan(&pending); err != nil || pending != 1 {
				t.Fatalf("confirmed revocation did not purge just its queue: retained=%d, err=%v", pending, err)
			}
			if saved, err := devices.GetDevice(ctx, device.GetJID()); err != nil || qrauth.Fingerprint(saved) != qrauth.Fingerprint(device) {
				t.Fatalf("history cleanup changed the guarded credential: %v", err)
			}
			remove := func() error { return devices.DeleteDeviceWithHistory(ctx, device) }
			if dialect == "sqlite" {
				retryWithSQLiteWriter(t, ctx, raw, remove)
			} else if err := remove(); err != nil {
				t.Fatal(err)
			}
			var retained int
			if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM qr_auth_history_notifications").Scan(&retained); err != nil || retained != 0 {
				t.Fatalf("device deletion retained history data or tombstones: count=%d, err=%v", retained, err)
			}
			t.Logf("recovered %d notifications acknowledged before process exit and handled media, webhook and receipt retries", total)
		})
	}
}

func TestQRHistoryTransportContinuesWhilePublicationWaits(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	raw, devices, _ := openReceiptFixtureStore(t, "sqlite", t.TempDir(), "", true)
	if err := qrauth.Migrate(ctx, raw, "sqlite"); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, "INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)", uuid.New(), uuid.New()); err != nil {
		t.Fatal(err)
	}
	jid, _ := types.ParseJID(historyFixtureJID)
	device := devices.NewDevice()
	device.ID = &jid
	saveHistoryTestDevice(t, device)
	id := uuid.New()
	client := historyFixtureClient(t, devices, id, "http://%")
	queue := client.run.receiptSession.history
	if !client.handleReceiptEvent(receiptHistoryMessage(t, "ready")) {
		t.Fatal("could not prepare the history notification")
	}
	item, _, err := queue.ClaimTransport(ctx, time.Now(), time.Minute)
	if err != nil || item == nil {
		t.Fatalf("could not claim the notification for download: %v", err)
	}
	if err := queue.SaveDownloaded(ctx, item, []byte("cached payload")); err != nil {
		t.Fatal(err)
	}
	if !client.handleReceiptEvent(receiptHistoryMessage(t, "download")) {
		t.Fatal("could not queue independent transport work")
	}
	w := client.service.(*whatsmeowService)
	var releases []func()
	for range historyDeliveryLimit {
		release, err := w.reserveHistoryDelivery(ctx)
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, release)
	}
	defer func() {
		for _, release := range releases[1:] {
			release()
		}
	}()

	type publicationResult struct {
		job *qrauth.HistoryJob
		err error
	}
	publication := make(chan publicationResult, 1)
	go func() {
		job, _, release, err := client.claimHistoryPublication(ctx)
		if release != nil {
			release()
		}
		publication <- publicationResult{job, err}
	}()

	transport, _, _, err := client.claimHistoryTransport(ctx)
	if err != nil || transport == nil || transport.MessageID != "download" {
		t.Fatalf("waiting publication delayed another download: %v", err)
	}
	var unclaimed bool
	if err := raw.QueryRowContext(ctx, "SELECT claim_id IS NULL FROM qr_auth_history_notifications WHERE instance_id = $1 AND message_id = 'ready'", id).Scan(&unclaimed); err != nil || !unclaimed {
		t.Fatalf("the job was claimed before delivery capacity was available: %v", err)
	}
	select {
	case result := <-publication:
		t.Fatalf("publication skipped waiting for capacity: %v", result.err)
	default:
	}
	releases[0]()
	result := <-publication
	if result.err != nil || result.job == nil || result.job.MessageID != "ready" || string(result.job.Payload) != "cached payload" {
		t.Fatalf("the admitted publisher did not load the cached job: %v", result.err)
	}

	repository := client.instanceRepository.(historyFixtureRepository)
	repository.instance.Webhook = ""
	if err := queue.SaveDownloaded(ctx, transport, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	lastSlot, err := w.reserveHistoryDelivery(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lastSlot()
	job, _, release, err := client.claimHistoryPublication(ctx)
	if release != nil {
		release()
	}
	if err != nil || job == nil || release != nil || job.MessageID != transport.MessageID {
		t.Fatalf("history without a destination waited for a publication slot: %v", err)
	}
	if job.Payload != nil {
		t.Fatal("history without a destination loaded the cached payload")
	}

	repository.instance.Webhook = "http://%"
	if err := client.processReceiptHistory(ctx, client.WAClient, job, false); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("a route enabled after admission did not require a publication slot: %v", err)
	}
	repository.instance.Webhook = ""
	select {
	case <-client.run.receiptSession.historyWake:
	default:
	}
	var checks int
	closeErr := errors.New("fixture instance transaction failed to close")
	repository.afterHistoryCheck = func() error {
		checks++
		if checks == 2 {
			return closeErr
		}
		return nil
	}
	client.instanceRepository = repository
	if err := client.processReceiptHistory(ctx, client.WAClient, job, false); !errors.Is(err, closeErr) {
		t.Fatalf("the fixture did not fail after the receipt transitioned: %v", err)
	}
	select {
	case <-client.run.receiptSession.historyWake:
	default:
		t.Fatal("the transport worker was not woken for the committed receipt")
	}
	receipt, _, _, err := client.claimHistoryTransport(ctx)
	if err != nil || receipt == nil || receipt.State != qrauth.HistoryReceiptPending || receipt.MessageID != job.MessageID {
		t.Fatalf("the persisted receipt did not remain available for transport: %v", err)
	}
}
