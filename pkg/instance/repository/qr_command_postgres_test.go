package instance_repository

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

func TestQRCommandsOnPostgres(t *testing.T) {
	db := newQRPostgresTestDB(t)
	ctx := context.Background()
	repo := NewInstanceRepository(db)
	id := uuid.NewString()
	fingerprint := strings.Repeat("a", 64)
	requested := instance_model.Instance{Id: id, Name: id, Token: id, ClientName: "synthetic-host"}
	command := func() QRDelete {
		return QRDelete{
			InstanceID: id, OperationID: uuid.NewString(), ClientName: requested.ClientName,
			Agent: id, Fingerprint: fingerprint,
		}
	}
	notLive := func() bool { return false }

	// A failing receipt INSERT must roll back the creation.
	if err := repo.CreateQR(ctx, requested, fingerprint+"a", false); err == nil {
		t.Fatal("invalid receipt unexpectedly committed")
	}
	if _, err := repo.GetInstanceByID(id); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("instance committed without its receipt: %v", err)
	}

	// The callers use different pool connections and lose the first response.
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- repo.CreateQR(ctx, requested, fingerprint, false) }()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var count int64
	if err := db.Model(&instance_model.QRCommand{}).
		Where("instance_id = ?", id).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("concurrent creates produced %d receipts: %v", count, err)
	}
	if err := repo.CreateQR(ctx, requested, strings.Repeat("b", 64), false); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("changed request did not conflict: %v", err)
	}

	if err := repo.UpdateConnected(id, true, ""); err != nil {
		t.Fatal(err)
	}
	protected := command()
	outcome, _, err := repo.DeleteQR(ctx, protected, notLive)
	if err != nil || outcome != QRKept {
		t.Fatalf("connected instance must be kept: %q %v", outcome, err)
	}
	if err := repo.UpdateConnected(id, false, ""); err != nil {
		t.Fatal(err)
	}
	outcome, _, err = repo.DeleteQR(ctx, protected, notLive)
	if err != nil || outcome != QRKept {
		t.Fatalf("a delayed command overrode its stored cancellation: %q %v", outcome, err)
	}
	if outcome, err := repo.ReadQRDelete(ctx, id, protected.OperationID, "foreign-host", ""); outcome != "" || !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("foreign host obtained a deletion receipt: %q %v", outcome, err)
	}

	broken := command()
	broken.Fingerprint += "a"
	if _, _, err := repo.DeleteQR(ctx, broken, notLive); err == nil {
		t.Fatal("invalid deletion receipt unexpectedly committed")
	}
	if _, err := repo.GetInstanceByID(id); err != nil {
		t.Fatalf("failed receipt did not roll back deletion: %v", err)
	}

	removal := command()
	outcome, _, err = repo.DeleteQR(ctx, removal, notLive)
	if err != nil || outcome != QRDeleted {
		t.Fatalf("disconnected instance not deleted: %q %v", outcome, err)
	}
	// A new repository instance represents a restarted process.
	peer := NewInstanceRepository(db.Session(&gorm.Session{NewDB: true}))
	if outcome, err := peer.ReadQRDelete(ctx, id, removal.OperationID, requested.ClientName, ""); err != nil || outcome != QRDeleted {
		t.Fatalf("deleted receipt did not survive restart: %q %v", outcome, err)
	}
	if err := peer.CreateQR(ctx, requested, fingerprint, false); !errors.Is(err, ErrQRInstanceRetired) {
		t.Fatalf("delayed create revived the old UUID: %v", err)
	}
	if _, err := peer.Create(requested); !errors.Is(err, ErrQRInstanceRetired) {
		t.Fatalf("legacy create revived a retired coordinated UUID: %v", err)
	}
}

func TestQRDeletionCanRetireAnAbsentUUID(t *testing.T) {
	repo := NewInstanceRepository(newQRPostgresTestDB(t))
	ctx := context.Background()
	id := uuid.NewString()
	agent := uuid.NewString()
	fingerprint := strings.Repeat("a", 64)
	command := QRDelete{
		InstanceID: id, OperationID: uuid.NewString(), ClientName: "synthetic-host",
		Agent: agent, Fingerprint: fingerprint,
	}
	outcome, _, err := repo.DeleteQR(ctx, command, func() bool { return false })
	if err != nil || outcome != QRAbsent {
		t.Fatalf("initial absence must be durable: %q %v", outcome, err)
	}
	if err := repo.CreateQR(ctx, instance_model.Instance{Id: id, Name: agent, Token: agent, ClientName: command.ClientName}, fingerprint, false); !errors.Is(err, ErrQRInstanceRetired) {
		t.Fatalf("old create reached the producer after confirmed removal: %v", err)
	}
}

func TestQRCreateSerializesTheNameAcrossDifferentIDs(t *testing.T) {
	repo := NewInstanceRepository(newQRPostgresTestDB(t))
	ctx := context.Background()
	name := uuid.NewString()
	fingerprint := strings.Repeat("a", 64)
	results := make(chan error, 2)
	for range 2 {
		go func() {
			request := instance_model.Instance{
				Id: uuid.NewString(), Name: name, Token: uuid.NewString(), ClientName: "synthetic-host",
			}
			results <- repo.CreateQR(ctx, request, fingerprint, false)
		}()
	}
	successes, conflicts := 0, 0
	for range 2 {
		err := <-results
		if err == nil {
			successes++
		} else if errors.Is(err, ErrQRCommandConflict) {
			conflicts++
		} else {
			t.Fatal(err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("concurrent same-name commands: %d created, %d conflicts", successes, conflicts)
	}
}

func TestQRStartupSelectionKeepsSavedConnectionsOnTheirHost(t *testing.T) {
	db := newQRPostgresTestDB(t)
	before := NewInstanceRepository(db)
	host := "synthetic-startup-" + uuid.NewString()
	other := host + "-other"
	newConnection := func(client string, connected bool) string {
		id := uuid.NewString()
		row := instance_model.Instance{Id: id, Name: id, Token: id, ClientName: client, Connected: connected}
		if _, err := before.Create(row); err != nil {
			t.Fatal(err)
		}
		return id
	}
	active := map[string]bool{newConnection(host, true): true, newConnection(host, true): true}
	newConnection(host, false)
	newConnection(other, true)

	after := NewInstanceRepository(db.Session(&gorm.Session{NewDB: true}))
	rows, err := after.GetAllConnectedInstancesByClientName(host)
	if err != nil || len(rows) != 2 {
		t.Fatalf("restart selection: %d rows, %v", len(rows), err)
	}
	for _, row := range rows {
		if !active[row.Id] {
			t.Fatalf("startup picked a disconnected or foreign instance: %s", row.Id)
		}
	}
}

func TestQRForceRemovalUnlinkSurvivesRestart(t *testing.T) {
	db := newQRPostgresTestDB(t)
	first := NewInstanceRepository(db)
	ctx := context.Background()
	id := uuid.NewString()
	jid := "15551234567:23@s.whatsapp.net"
	proxy := `{"host":"proxy.example.test","required":true}`
	instance := instance_model.Instance{Id: id, Jid: jid, Proxy: proxy, Name: id, Token: id, ClientName: "unlink-test-host"}
	if _, err := first.Create(instance); err != nil {
		t.Fatal(err)
	}
	command := QRDelete{InstanceID: id, OperationID: uuid.NewString(), Agent: id,
		ClientName: instance.ClientName, Fingerprint: strings.Repeat("a", 64), Force: true}
	if outcome, _, err := first.DeleteQR(ctx, command, func() bool { return true }); err != nil || outcome != QRDeleted {
		t.Fatalf("force removal failed: %s %v", outcome, err)
	}
	restarted := NewInstanceRepository(db)
	status, err := restarted.ReadQRDeleteReceipt(ctx, id, command.OperationID, instance.ClientName, "")
	if err != nil || status.Outcome != QRDeleted || !status.UnlinkPending {
		t.Fatalf("the local delete did not preserve the pending device unlink: %+v %v", status, err)
	}
	now := time.Now().UTC()
	if job, err := restarted.ClaimQRUnlink(ctx, "other-host", now); err != nil || job != nil {
		t.Fatalf("unrelated host claimed the job: %+v %v", job, err)
	}
	job, err := restarted.ClaimQRUnlink(ctx, instance.ClientName, now)
	if err != nil || job == nil || job.UnlinkJID == nil || *job.UnlinkJID != jid || job.UnlinkProxy == nil || *job.UnlinkProxy != proxy {
		t.Fatalf("unlink inputs were not made durable: %v", err)
	}
	if retry, err := restarted.ClaimQRUnlink(ctx, instance.ClientName, now); err != nil || retry != nil {
		t.Fatalf("claim did not delay another attempt: %+v %v", retry, err)
	}
	if err := restarted.AcknowledgeQRUnlink(ctx, job); err != nil {
		t.Fatal(err)
	}
	restarted = NewInstanceRepository(db)
	resumed, err := restarted.ClaimQRUnlink(ctx, instance.ClientName, now.Add(2*time.Minute))
	if err != nil || resumed == nil || resumed.InstanceID != id || resumed.UnlinkCompletedAt == nil {
		t.Fatalf("the restarted worker lost the acknowledgement: %+v %v", resumed, err)
	}
	status, err = restarted.ReadQRDeleteReceipt(ctx, id, command.OperationID, instance.ClientName, "")
	if err != nil || !status.UnlinkPending {
		t.Fatalf("acknowledgement must retain pending local cleanup: %+v %v", status, err)
	}
	replacement := uuid.NewString()
	if _, err := restarted.Create(instance_model.Instance{Id: replacement, Name: replacement, Token: replacement, ClientName: instance.ClientName}); err != nil {
		t.Fatal(err)
	}
	if err := restarted.UpdateJid(replacement, jid); !errors.Is(err, ErrQRDeviceUnlinkPending) {
		t.Fatalf("pending unlink allowed reassignment: %v", err)
	}
	if err := restarted.CompleteQRUnlink(ctx, resumed); err != nil {
		t.Fatal(err)
	}
	if err := restarted.UpdateJid(replacement, jid); err != nil {
		t.Fatalf("completed unlink left the device unnecessarily reserved: %v", err)
	}
	status, err = restarted.ReadQRDeleteReceipt(ctx, id, command.OperationID, instance.ClientName, "")
	if err != nil || status.UnlinkPending {
		t.Fatalf("completed device unlink still reported pending: %+v %v", status, err)
	}
	var receipt instance_model.QRCommand
	if err := db.Where("instance_id = ? AND action = 'delete'", id).Take(&receipt).Error; err != nil ||
		receipt.UnlinkProxy != nil || receipt.UnlinkJID != nil || receipt.UnlinkCompletedAt == nil {
		t.Fatalf("completed unlink retained sensitive inputs or lost the receipt: %v", err)
	}
}

func TestRequiredProxySurvivesUpdatesAndReceiptReplay(t *testing.T) {
	db := newQRPostgresTestDB(t)
	repo := NewInstanceRepository(db)
	ctx := context.Background()
	id := uuid.NewString()
	requested := instance_model.Instance{
		Id: id, Name: id, Token: id, ClientName: "synthetic-host",
		Proxy: `{"host":"old-proxy.test","required":true}`,
	}
	fingerprint := strings.Repeat("a", 64)
	pin := QRProxyPin{
		Match: func(proxy string) (bool, bool) {
			return strings.Contains(proxy, "old-proxy.test"), strings.Contains(proxy, `"required":true`)
		},
	}
	if err := repo.CreateQR(ctx, requested, fingerprint, false, pin); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateProxy(id, ""); !errors.Is(err, ErrRequiredProxyRemoval) {
		t.Fatalf("removing the pinned proxy returned %v", err)
	}
	if err := repo.UpdateProxy(id, `{"host":"new-proxy.test"}`); err != nil {
		t.Fatal(err)
	}
	if err := repo.CreateQR(ctx, requested, fingerprint, false, pin); err != nil {
		t.Fatalf("identical command lost its receipt after proxy rotation: %v", err)
	}
	current, err := repo.GetInstanceByID(id)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(current.Proxy, `"required":true`) || !strings.Contains(current.Proxy, "new-proxy.test") {
		t.Fatalf("proxy refresh did not retain required state: %s", current.Proxy)
	}
}

func TestQRCancelAllowsDelayedCreateAndAbsenceGuardsExistingDevice(t *testing.T) {
	repo := NewInstanceRepository(newQRPostgresTestDB(t))
	ctx := context.Background()
	id := uuid.NewString()
	fingerprint := strings.Repeat("a", 64)
	command := QRDelete{
		InstanceID: id, OperationID: uuid.NewString(), ClientName: "synthetic-host",
		Agent: id, Fingerprint: fingerprint, Cancel: true,
	}
	outcome, _, err := repo.DeleteQR(ctx, command, nil)
	if err != nil || outcome != QRKept {
		t.Fatalf("cancel should not retire the absent UUID: %q %v", outcome, err)
	}
	instance := instance_model.Instance{Id: id, Name: id, Token: id, ClientName: command.ClientName}
	if err := repo.CreateQR(ctx, instance, fingerprint, false); err != nil {
		t.Fatalf("cancel retired a delayed create: %v", err)
	}
	command.Cancel, command.AbsentOnly, command.OperationID = false, true, uuid.NewString()
	outcome, _, err = repo.DeleteQR(ctx, command, nil)
	if err != nil || outcome != QRKept {
		t.Fatalf("absence detection should not delete a present device: %q %v", outcome, err)
	}
	if _, err := repo.GetInstanceByID(id); err != nil {
		t.Fatalf("absence confirmation removed an existing instance: %v", err)
	}
}
