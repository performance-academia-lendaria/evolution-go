package instance_repository

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	label_model "github.com/evolution-foundation/evolution-go/pkg/label/model"
	message_model "github.com/evolution-foundation/evolution-go/pkg/message/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func newQRPostgresTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	return openQRPostgresTestDB(t, "")
}

func openQRPostgresTestDB(t *testing.T, schema string) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("EVOLUTION_QR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set EVOLUTION_QR_TEST_DATABASE_URL to run with disposable PostgreSQL")
	}
	target, err := pgx.ParseConfig(dsn)
	if err != nil || target.Host != "127.0.0.1" || target.Database != "evolution_qr_test" ||
		target.Port == 0 || len(target.Fallbacks) != 0 || target.TLSConfig != nil {
		t.Fatal("the fixture is restricted to the disposable evolution_qr_test database on loopback")
	}
	if schema != "" {
		target.RuntimeParams["search_path"] = schema
	}
	connection := stdlib.OpenDB(*target)
	t.Cleanup(func() { connection.Close() })
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: connection}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if schema != "" {
		name := pgx.Identifier{schema}.Sanitize()
		if err := db.Exec("CREATE SCHEMA " + name).Error; err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db.Exec("DROP SCHEMA " + name + " CASCADE").Error; err != nil {
				t.Error(err)
			}
		})
	}
	if err := db.AutoMigrate(&instance_model.Instance{}, &label_model.Label{}, &message_model.Message{}, &instance_model.QRCommand{}); err != nil {
		t.Fatal(err)
	}

	return db
}

func TestExactConnectionSettingsOnPostgres(t *testing.T) {
	repository := NewInstanceRepository(newQRPostgresTestDB(t))
	id := uuid.NewString()
	stale := instance_model.Instance{Id: id, Name: id, Token: id, ClientName: "synthetic-host", Webhook: "disabled"}
	if _, err := repository.Create(stale); err != nil {
		t.Fatal(err)
	}
	if err := repository.UpdateConnected(id, true, ""); err != nil {
		t.Fatal(err)
	}
	if err := repository.UpdateQrcode(id, "synthetic-qr"); err != nil {
		t.Fatal(err)
	}

	type result struct {
		webhook string
		err     error
	}
	replies := make(chan result, 2)
	for _, webhook := range []string{"https://first.example.test/callback", "https://second.example.test/callback"} {
		go func() {
			request := stale
			request.Webhook = webhook
			replies <- result{webhook: webhook, err: repository.UpdateConnectionSettings(t.Context(), &request, true)}
		}()
	}
	var winner string
	for range 2 {
		reply := <-replies
		switch {
		case reply.err == nil && winner == "":
			winner = reply.webhook
		case errors.Is(reply.err, ErrInstanceWebhookConflict):
		default:
			t.Fatalf("only the first webhook may take ownership: %v", reply.err)
		}
	}
	current, err := repository.GetInstanceByID(id)
	if err != nil || winner == "" || current.Webhook != winner || !current.Connected || current.Qrcode != "synthetic-qr" {
		t.Fatal("a settings update changed the winning webhook or overwrote live fields")
	}
	wrongOwner := stale
	wrongOwner.ClientName = "another-host"
	wrongOwner.Webhook = winner
	for _, exact := range []bool{true, false} {
		if err := repository.UpdateConnectionSettings(t.Context(), &wrongOwner, exact); !errors.Is(err, gorm.ErrRecordNotFound) {
			t.Fatalf("foreign owner touched the existing row (exact=%t): %v", exact, err)
		}
	}
	if err := repository.UpdateProxy(id, "synthetic-proxy"); err != nil {
		t.Fatal(err)
	}
	if err := repository.UpdateDisconnected(id, false); err != nil {
		t.Fatal(err)
	}
	jid := "synthetic-" + id
	attempt := uuid.NewString()
	if err := repository.ReserveQRPairing(context.Background(), id, stale.ClientName, "", jid, attempt); err != nil {
		t.Fatal(err)
	}
	if err := repository.BeginQRPairingCredential(context.Background(), id, stale.ClientName, jid, attempt, "fixture"); err != nil {
		t.Fatal(err)
	}
	if err := repository.ResolveQRPairingReservation(context.Background(), id, stale.ClientName, jid, attempt, credentialSaved); err != nil {
		t.Fatal(err)
	}
	if err := repository.UpdatePairing(context.Background(), id, jid, attempt, nil); err != nil {
		t.Fatal(err)
	}
	current, err = repository.GetInstanceByID(id)
	if err != nil || current.Webhook != winner || current.Jid != jid || current.Proxy != "synthetic-proxy" {
		t.Fatal("a stale pairing callback must preserve the claimed webhook")
	}
	if _, _, err := repository.Delete(context.Background(), current, current.ClientName, func(context.Context, string) (instance_model.QRUnlinkCredential, error) {
		return instance_model.QRUnlinkCredential{Fingerprint: strings.Repeat("c", 64)}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.Create(*current); !errors.Is(err, ErrQRInstanceRetired) {
		t.Fatalf("legacy deletion allowed a previous runtime's UUID to be reused: %v", err)
	}
	if err := repository.UpdatePairing(context.Background(), id, "late-jid", attempt, nil); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("a stale update must not reinsert the deleted instance: %v", err)
	}
}

func TestSavedQRRetirementOnlyMarksItsOwnCompanionOffline(t *testing.T) {
	id := uuid.NewString()
	db := openQRPostgresTestDB(t, "qr_"+strings.ReplaceAll(id, "-", ""))
	repository := NewInstanceRepository(db)
	instance := instance_model.Instance{
		Id: id, Name: id, Token: id, ClientName: "fixture-host",
		Jid: "15550001838:2@s.whatsapp.net", Connected: true, Events: "MESSAGE",
	}
	if _, err := repository.Create(instance); err != nil {
		t.Fatal(err)
	}
	for _, assignment := range [][2]string{
		{"other-host", instance.Jid},
		{instance.ClientName, "15550001838:3@s.whatsapp.net"},
	} {
		if err := repository.MarkSavedQRDisconnected(t.Context(), id, assignment[0], assignment[1]); err != nil {
			t.Fatal(err)
		}
		current, err := repository.GetInstanceByID(id)
		if err != nil || !current.Connected {
			t.Fatalf("a stale retirement changed another assignment: %v", err)
		}
	}
	if err := repository.MarkSavedQRDisconnected(t.Context(), id, instance.ClientName, instance.Jid); err != nil {
		t.Fatal(err)
	}
	current, err := repository.GetInstanceByID(id)
	if err != nil || current.Connected || current.Jid != instance.Jid || current.Events != "MESSAGE" {
		t.Fatalf("retirement must change only the connected state: %v", err)
	}
}

func TestSavedQRLegacyConfirmationRequiresCurrentAssignment(t *testing.T) {
	id := uuid.NewString()
	db := openQRPostgresTestDB(t, "qr_"+strings.ReplaceAll(id, "-", ""))
	repository := NewInstanceRepository(db)
	instance := instance_model.Instance{
		Id: id, Name: id, Token: id, ClientName: "fixture-host",
		Jid: "15550001838:2@s.whatsapp.net", Webhook: "https://receiver.example.test/inbound",
		Events: "MESSAGE", DisconnectReason: "Reconnecting",
	}
	if _, err := repository.Create(instance); err != nil {
		t.Fatal(err)
	}
	stale := instance
	stale.ClientName = "other-host"
	err := repository.ConfirmQRLegacySession(t.Context(), &stale, func(*instance_model.Instance) error {
		t.Fatal("the previous host passed verification")
		return nil
	})
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("stale assignment returned %v", err)
	}

	socketClosed := errors.New("socket closed")
	err = repository.ConfirmQRLegacySession(t.Context(), &instance, func(*instance_model.Instance) error {
		return socketClosed
	})
	if !errors.Is(err, socketClosed) {
		t.Fatalf("failed socket proof returned %v", err)
	}
	current, err := repository.GetInstanceByID(id)
	if err != nil || current.Connected || current.DisconnectReason != instance.DisconnectReason {
		t.Fatalf("rejected confirmation changed online state: %v", err)
	}

	renewed := "https://receiver.example.test/new-callback"
	if err := db.Model(&instance_model.Instance{}).Where("id = ?", id).Update("webhook", renewed).Error; err != nil {
		t.Fatal(err)
	}
	err = repository.WithQRLegacyDevice(t.Context(), &instance, func(*instance_model.Instance) error {
		t.Fatal("a credential read with the old callback passed verification")
		return nil
	})
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("credential read with a stale callback returned %v", err)
	}
	err = repository.WithQRLegacyAssignment(t.Context(), &instance, func(locked *instance_model.Instance) error {
		if locked.Webhook != renewed || locked.Jid != instance.Jid || locked.ClientName != instance.ClientName {
			t.Fatal("delivery proof did not use the current route of the exact assignment")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	err = repository.ConfirmQRLegacySession(t.Context(), &instance, func(locked *instance_model.Instance) error {
		if locked.Id != id || locked.Jid != instance.Jid || locked.Webhook != renewed || locked.Connected {
			t.Fatal("unexpected assignment under the lock")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	current, err = repository.GetInstanceByID(id)
	if err != nil || !current.Connected || current.DisconnectReason != "" || current.Jid != instance.Jid ||
		current.Webhook != renewed || current.Events != instance.Events || current.HasQRAuthProof() {
		t.Fatalf("confirmation failed or changed the scoped assignment: %v", err)
	}
}
