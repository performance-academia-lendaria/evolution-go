package whatsmeow_service

import (
	"context"
	"errors"
	"testing"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/runtime"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	_ "modernc.org/sqlite"
)

type logoutFixtureRepository struct {
	instance_repository.InstanceRepository
	instance *instance_model.Instance
}

func (r logoutFixtureRepository) GetInstanceByIDContext(context.Context, string) (*instance_model.Instance, error) {
	return r.instance, nil
}

func TestLegacyLogoutFinishesDeviceCleanupAfterDeadline(t *testing.T) {
	container, err := sqlstore.New(t.Context(), "sqlite", "file::memory:?_pragma=foreign_keys(1)", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer container.Close()
	device := container.NewDevice()
	jid := types.JID{User: "15551234567", Device: 46, Server: types.DefaultUserServer}
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(t.Context()); err != nil {
		t.Fatal(err)
	}
	device.Container = confirmedLogoutStore{
		DeviceContainer: container,
		beforeDelete:    func(context.Context, *store.Device) error { return nil },
	}
	const id = "logout-fixture"
	client := &whatsmeow.Client{Store: device}
	service := whatsmeowService{
		instanceRepository: logoutFixtureRepository{instance: &instance_model.Instance{Id: id, Jid: jid.String()}},
		clientPointer:      runtime_registry.NewMap(map[string]*whatsmeow.Client{id: client}),
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := service.withLegacyQRLogout(ctx, id, client, func(networkCtx context.Context) error {
		// Simulate the deadline expiring after the server acknowledges logout.
		cancel()
		return device.Delete(networkCtx)
	}); err != nil {
		t.Fatalf("acknowledged logout did not finish local cleanup: %v", err)
	}
	if device, err := container.GetDevice(t.Context(), jid); device != nil || err != nil {
		t.Fatalf("the acknowledged device remained in storage: %v", err)
	}
}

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
