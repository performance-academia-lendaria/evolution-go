package qrauth

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/types"
)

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
	if _, err := raw.ExecContext(ctx, `CREATE TRIGGER reject_pairing_receipt BEFORE UPDATE ON qr_auth_pairing_attempts
		BEGIN SELECT RAISE(FAIL, 'fixture prohibits the receipt update'); END`); err != nil {
		t.Fatal(err)
	}
	if err := devices.SavePairing(ctx, attempt, newDevice); err == nil {
		t.Fatal("credential and receipt appeared to commit despite the receipt failure")
	}
	if device, err := devices.GetDevice(ctx, jid); device != nil || err != nil {
		t.Fatalf("SDK credential survived rollback: %v", err)
	}
	var count int
	if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM qr_auth_pairing_attempts").Scan(&count); err != nil || count != 0 {
		t.Fatalf("receipt survived rollback: count=%d, err=%v", count, err)
	}
	if _, err := raw.ExecContext(ctx, "DROP TRIGGER reject_pairing_receipt"); err != nil {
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
}
