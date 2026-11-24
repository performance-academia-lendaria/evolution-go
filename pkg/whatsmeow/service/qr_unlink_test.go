package whatsmeow_service

import (
	"context"
	"errors"
	"testing"

	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	_ "modernc.org/sqlite"
)

func TestLogoutGuardSurvivesTheFirstDeviceSave(t *testing.T) {
	ctx := context.Background()
	container, err := sqlstore.New(ctx, "sqlite", "file::memory:?_pragma=foreign_keys(1)", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer container.Close()
	device := container.NewDevice()
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	unavailable := errors.New("instance database unavailable")
	acknowledgement := unavailable
	device.Container = confirmedLogoutStore{
		DeviceContainer: device.Container,
		beforeDelete:    func(context.Context, *store.Device) error { return acknowledgement },
	}
	if err := device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if err := device.Delete(ctx); !errors.Is(err, unavailable) {
		t.Fatalf("first save bypassed the logout guard: %v", err)
	}
	if saved, err := container.GetDevice(ctx, jid); err != nil || saved == nil {
		t.Fatalf("failed acknowledgement lost the credential: %v", err)
	}
	acknowledgement = nil
	if err := device.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if saved, err := container.GetDevice(ctx, jid); err != nil || saved != nil {
		t.Fatalf("confirmed logout did not clear the credential: %v", err)
	}
}

func TestUnlinkWorkerDoesNotEraseCredentialsOnUnclassifiedSDKLogout(t *testing.T) {
	ctx := context.Background()
	container, err := sqlstore.New(ctx, "sqlite", "file::memory:?_pragma=foreign_keys(1)", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer container.Close()
	device := container.NewDevice()
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	device.Container = retainedUnlinkStore{DeviceContainer: device.Container}
	if err := device.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if saved, err := container.GetDevice(ctx, jid); err != nil || saved == nil {
		t.Fatalf("unclassified logout erased the device's durable credentials: %v", err)
	}
}
