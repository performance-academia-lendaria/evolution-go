package instance_repository

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/types/events"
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
	rows, err := after.GetInstancesToRestore(host)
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
	automatic := command
	automatic.OperationID, automatic.Force = uuid.NewString(), false
	if outcome, _, err := first.DeleteQR(ctx, automatic, func() bool { return false }); err != nil || outcome != QRKept {
		t.Fatalf("automatic cleanup lost a paired companion: %s %v", outcome, err)
	}
	if _, _, err := first.DeleteQR(ctx, command, func() bool { return true }); !errors.Is(err, ErrQRPairingCredentialUncertain) {
		t.Fatalf("force removal accepted an unverified credential: %v", err)
	}
	credential := strings.Repeat("c", 64)
	command.LookupUnlinkCredential = func(_ context.Context, savedJID string) (instance_model.QRUnlinkCredential, error) {
		if savedJID != jid {
			t.Fatalf("the removal requested proof for the wrong JID: %s", savedJID)
		}
		return instance_model.QRUnlinkCredential{Fingerprint: credential}, nil
	}
	if outcome, _, err := first.DeleteQR(ctx, command, func() bool { return true }); err != nil || outcome != QRDeleted {
		t.Fatalf("force removal failed: %s %v", outcome, err)
	}
	restarted := NewInstanceRepository(db)
	status, err := restarted.ReadQRDeleteReceipt(ctx, id, command.OperationID, instance.ClientName, "")
	if err != nil || status.Outcome != QRDeleted || !status.UnlinkPending {
		t.Fatalf("the local delete did not preserve the pending device unlink: %+v %v", status, err)
	}
	absence := command
	absence.OperationID, absence.Force, absence.AbsentOnly = uuid.NewString(), false, true
	if outcome, _, err := restarted.DeleteQR(ctx, absence, func() bool { return false }); err != nil || outcome != QRAbsent {
		t.Fatalf("absence query could not reconcile the local row: %s %v", outcome, err)
	}
	if alias, err := restarted.ReadQRDeleteReceipt(ctx, id, absence.OperationID, instance.ClientName, ""); err != nil || !alias.UnlinkPending {
		t.Fatalf("separate absence receipt obscured the unlink: %+v %v", alias, err)
	}
	foreignAbsence := absence
	foreignAbsence.OperationID, foreignAbsence.ClientName = uuid.NewString(), "other-host"
	if _, _, err := restarted.DeleteQR(ctx, foreignAbsence, func() bool { return false }); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("a foreign host reported its own terminal absence: %v", err)
	}
	now := time.Now().UTC()
	if job, err := restarted.ClaimQRUnlink(ctx, "other-host", now); err != nil || job != nil {
		t.Fatalf("unrelated host claimed the job: %+v %v", job, err)
	}
	if job, err := restarted.ClaimConfirmedQRUnlink(ctx, instance.ClientName, now); err != nil || job != nil {
		t.Fatalf("the cleanup-only worker claimed a network unlink: %+v %v", job, err)
	}
	job, err := restarted.ClaimQRUnlink(ctx, instance.ClientName, now)
	if err != nil || job == nil || job.UnlinkJID == nil || *job.UnlinkJID != jid || job.UnlinkProxy == nil || *job.UnlinkProxy != proxy ||
		job.UnlinkCredentialFingerprint == nil || *job.UnlinkCredentialFingerprint != credential {
		t.Fatalf("unlink inputs were not made durable: %v", err)
	}
	if retry, err := restarted.ClaimQRUnlink(ctx, instance.ClientName, now); err != nil || retry != nil {
		t.Fatalf("claim did not delay another attempt: %+v %v", retry, err)
	}
	if err := restarted.AcknowledgeQRUnlink(ctx, job); err != nil {
		t.Fatal(err)
	}
	restarted = NewInstanceRepository(db)
	resumed, err := restarted.ClaimConfirmedQRUnlink(ctx, instance.ClientName, now.Add(2*time.Minute))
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
	if err := db.Where("instance_id = ? AND action = 'delete' AND operation_id = ?", id, command.OperationID).Take(&receipt).Error; err != nil ||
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

func TestConfirmedUnlinkSurvivesRestartForCompanionAliasesOnSameHost(t *testing.T) {
	db := newQRPostgresTestDB(t)
	repo := NewInstanceRepository(db)
	ctx := context.Background()
	jid := "15551234567:31@s.whatsapp.net"
	owner := "synthetic-shared-auth-" + uuid.NewString()
	sharedOwner := "same-auth-store-" + uuid.NewString()
	otherOwner := "other-auth-store-" + uuid.NewString()
	sharedStore, foreignStore := uuid.NewString(), uuid.NewString()
	original, replacement := strings.Repeat("c", 64), strings.Repeat("d", 64)
	for _, alias := range []struct{ owner, credential, store string }{
		{owner, original, sharedStore}, {owner, original, ""}, {owner, replacement, sharedStore},
		{sharedOwner, original, sharedStore}, {otherOwner, original, foreignStore},
	} {
		id := uuid.NewString()
		if _, err := repo.Create(instance_model.Instance{Id: id, Jid: jid, Name: id, Token: id, ClientName: alias.owner}); err != nil {
			t.Fatal(err)
		}
		command := QRDelete{InstanceID: id, OperationID: uuid.NewString(), Agent: id,
			ClientName: alias.owner, Fingerprint: strings.Repeat("a", 64), Force: true,
			LookupUnlinkCredential: func(context.Context, string) (instance_model.QRUnlinkCredential, error) {
				return instance_model.QRUnlinkCredential{Fingerprint: alias.credential, AuthStore: alias.store}, nil
			}}
		if outcome, _, err := repo.DeleteQR(ctx, command, func() bool { return false }); err != nil || outcome != QRDeleted {
			t.Fatalf("could not persist the unlink: %q %v", outcome, err)
		}
	}
	now := time.Now().UTC()
	legacy := instance_model.QRCommand{
		InstanceID: uuid.NewString(), OperationID: uuid.NewString(), Action: "delete", ClientName: owner,
		Fingerprint: strings.Repeat("a", 64), Outcome: QRDeleted, UnlinkJID: &jid,
	}
	due := now.Add(-time.Minute)
	legacy.UnlinkDueAt = &due
	if err := db.Create(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	job, err := repo.ClaimQRUnlink(ctx, owner, now)
	if err != nil || job == nil || job.InstanceID == legacy.InstanceID {
		t.Fatalf("could not claim the first unlink: %v", err)
	}
	if err := repo.AcknowledgeQRUnlink(ctx, job); err != nil {
		t.Fatal(err)
	}
	restarted := NewInstanceRepository(db)
	alias, err := restarted.ClaimQRUnlink(ctx, owner, now)
	if err != nil || alias == nil || alias.UnlinkCompletedAt == nil || alias.InstanceID == job.InstanceID {
		t.Fatalf("same-host receipt lost the confirmation: %+v %v", alias, err)
	}
	different, err := restarted.ClaimQRUnlink(ctx, owner, now)
	if err != nil || different == nil || different.UnlinkCompletedAt != nil || different.UnlinkCredentialFingerprint == nil ||
		*different.UnlinkCredentialFingerprint != replacement {
		t.Fatalf("confirmation crossed credentials for the same JID: %+v %v", different, err)
	}
	shared, err := restarted.ClaimQRUnlink(ctx, sharedOwner, now)
	if err != nil || shared == nil || shared.UnlinkCompletedAt == nil {
		t.Fatalf("confirmation did not reach the other host using the same store: %+v %v", shared, err)
	}
	foreign, err := restarted.ClaimQRUnlink(ctx, otherOwner, now)
	if err != nil || foreign == nil || foreign.UnlinkCompletedAt != nil {
		t.Fatalf("confirmation crossed authentication stores: %+v %v", foreign, err)
	}
}

func TestQRForceRemovalRetiresInstanceWithoutSavedDevice(t *testing.T) {
	db := newQRPostgresTestDB(t)
	repo := NewInstanceRepository(db)
	id, owner, operation := uuid.NewString(), uuid.NewString(), uuid.NewString()
	jid := id + ":42@s.whatsapp.net"
	ctx := t.Context()
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: owner,
		Jid: jid}); err != nil {
		t.Fatal(err)
	}
	command := QRDelete{InstanceID: id, OperationID: operation, Agent: id, ClientName: owner,
		Fingerprint: strings.Repeat("a", 64), Force: true,
		LookupUnlinkCredential: func(context.Context, string) (instance_model.QRUnlinkCredential, error) {
			return instance_model.QRUnlinkCredential{}, nil
		}}
	if outcome, _, err := repo.DeleteQR(ctx, command, nil); err != nil || outcome != QRDeleted {
		t.Fatalf("a stale instance could not be retired after a successful credential lookup: %s %v", outcome, err)
	}
	if status, err := repo.ReadQRDeleteReceipt(ctx, id, operation, owner, ""); err != nil || !status.UnlinkPending || !status.UnlinkReconciliationRequired {
		t.Fatalf("retiring the stale instance lost the unverified unlink: %+v %v", status, err)
	}
	alias := command
	alias.OperationID = uuid.NewString()
	if outcome, _, err := repo.DeleteQR(ctx, alias, nil); err != nil || outcome != QRAbsent {
		t.Fatalf("a new receipt did not confirm the instance was absent: %s %v", outcome, err)
	}
	if status, err := repo.ReadQRDeleteReceipt(ctx, id, alias.OperationID, owner, ""); err != nil || !status.UnlinkPending || !status.UnlinkReconciliationRequired {
		t.Fatalf("the absent receipt hid the previous unlink that needs reconciliation: %+v %v", status, err)
	}
	var receipt instance_model.QRCommand
	if err := db.Where("instance_id = ? AND operation_id = ?", id, operation).Take(&receipt).Error; err != nil ||
		!receipt.UnlinkReconciliationRequired || receipt.UnlinkCredentialFingerprint != nil {
		t.Fatalf("the unverified unlink was not marked for reconciliation: %v", err)
	}
	if job, err := repo.ClaimQRUnlink(ctx, owner, time.Now().Add(time.Second)); err != nil || job != nil {
		t.Fatalf("a receipt marked for reconciliation could be claimed: %v", err)
	}
	replacement := uuid.NewString()
	if _, err := repo.Create(instance_model.Instance{Id: replacement, Name: replacement, Token: replacement, ClientName: "other-host"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateJid(replacement, jid); err != nil {
		t.Fatalf("a receipt marked for reconciliation prevented JID reuse: %v", err)
	}
}

func TestConfirmedLogoutClearsOnlyTheExpectedPairing(t *testing.T) {
	repo := NewInstanceRepository(newQRPostgresTestDB(t))
	id := uuid.NewString()
	jid := "15551234567:32@s.whatsapp.net"
	if _, err := repo.Create(instance_model.Instance{Id: id, Jid: jid, Qrcode: "test", Name: id, Token: id, ClientName: "fixture"}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.UpdateLoggedOut(id, "15551234567:31@s.whatsapp.net", "old logout", "", instance_model.QRUnlinkCredential{}); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("stale logout could overwrite another pairing: %v", err)
	}
	if _, err := repo.UpdateLoggedOut(id, jid, "confirmed logout", "", instance_model.QRUnlinkCredential{}); err != nil {
		t.Fatal(err)
	}
	cleared, err := repo.GetInstanceByID(id)
	if err != nil || cleared.Jid != "" || cleared.Qrcode != "" || cleared.DisconnectReason != "confirmed logout" {
		t.Fatalf("confirmed logout retained stale pairing state: %+v %v", cleared, err)
	}
}

func TestLegacyLogoutDoesNotClearAConcurrentPairingAssignment(t *testing.T) {
	db := openQRPostgresTestDB(t, "concurrent_logout_"+uuid.NewString()[:8])
	repo := NewInstanceRepository(db)
	id := uuid.NewString()
	jid := "15551234567:32@s.whatsapp.net"
	replacement := "15551234567:33@s.whatsapp.net"
	if _, err := repo.Create(instance_model.Instance{Id: id, Jid: jid, Name: id, Token: id, ClientName: "saved-owner"}); err != nil {
		t.Fatal(err)
	}
	writer := db.Begin()
	defer writer.Rollback()
	if err := writer.Exec("UPDATE instances SET jid = ? WHERE id = ?", replacement, id).Error; err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := repo.UpdateLoggedOut(id, jid, "confirmed logout", "", instance_model.QRUnlinkCredential{
			Fingerprint: strings.Repeat("e", 64),
		})
		result <- err
	}()
	select {
	case err := <-result:
		t.Fatalf("logout did not wait for the legacy writer: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := writer.Commit().Error; err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("logout accepted an assignment changed by a legacy writer: %v", err)
	}
	row, err := repo.GetInstanceByID(id)
	if err != nil || row.Jid != replacement || row.LegacyLogoutReceiptID != nil {
		t.Fatalf("logout changed the replacement pairing: %v", err)
	}
}

func TestConfirmedLogoutAcknowledgesPendingAliasBeforeRemovingDevice(t *testing.T) {
	repo := NewInstanceRepository(newQRPostgresTestDB(t))
	ctx := context.Background()
	first, second := uuid.NewString(), uuid.NewString()
	jid, owner := "15551234567:33@s.whatsapp.net", "synthetic-two-aliases-"+uuid.NewString()
	for _, id := range []string{first, second} {
		if _, err := repo.Create(instance_model.Instance{Id: id, Jid: jid, Name: id, Token: id, ClientName: owner}); err != nil {
			t.Fatal(err)
		}
	}
	credential := strings.Repeat("c", 64)
	command := QRDelete{InstanceID: first, OperationID: uuid.NewString(), Agent: first,
		ClientName: owner, Fingerprint: strings.Repeat("a", 64), Force: true,
		LookupUnlinkCredential: func(context.Context, string) (instance_model.QRUnlinkCredential, error) {
			return instance_model.QRUnlinkCredential{Fingerprint: credential}, nil
		}}
	if outcome, _, err := repo.DeleteQR(ctx, command, func() bool { return false }); err != nil || outcome != QRDeleted {
		t.Fatalf("could not retire the first alias: %s %v", outcome, err)
	}
	if _, err := repo.UpdateLoggedOut(second, jid, "confirmed logout", owner, instance_model.QRUnlinkCredential{Fingerprint: credential}); err != nil {
		t.Fatal(err)
	}
	job, err := repo.ClaimQRUnlink(ctx, owner, time.Now().UTC())
	if err != nil || job == nil || job.OperationID != command.OperationID || job.UnlinkCompletedAt == nil {
		t.Fatalf("normal logout lost the acknowledgement for its alias: %+v %v", job, err)
	}
	if assigned, err := repo.IsQRDeviceAssigned(ctx, jid); assigned || err != nil {
		t.Fatalf("the same transaction did not clear the assignment: %v %v", assigned, err)
	}
}

func TestLegacyLogoutRetainsCredentialCleanupAfterRestart(t *testing.T) {
	db := newQRPostgresTestDB(t)
	repo := NewInstanceRepository(db)
	ctx := t.Context()
	id, owner := uuid.NewString(), uuid.NewString()
	jid, credential := id+":42@s.whatsapp.net", strings.Repeat("c", 64)
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, Jid: jid, Connected: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.UpdateLoggedOut(id, jid, "confirmed logout", owner, instance_model.QRUnlinkCredential{Fingerprint: credential}); err != nil {
		t.Fatal(err)
	}
	restarted := NewInstanceRepository(db)
	instance, err := restarted.GetInstanceByID(id)
	if err != nil || instance.Connected || instance.Jid != "" {
		t.Fatalf("logout did not clear the old assignment: %+v, %v", instance, err)
	}
	job, err := restarted.ClaimQRUnlink(ctx, owner, time.Now().Add(time.Second))
	if err != nil || job == nil || job.InstanceID != id || job.Outcome != QRKept || job.UnlinkCompletedAt == nil ||
		job.UnlinkJID == nil || *job.UnlinkJID != jid || job.UnlinkCredentialFingerprint == nil || *job.UnlinkCredentialFingerprint != credential {
		t.Fatalf("restart lost the confirmed cleanup for the original credential: %+v, %v", job, err)
	}
	if outcome, _, err := restarted.Delete(ctx, instance, owner, nil); err != nil || outcome != QRDeleted {
		t.Fatalf("could not retire the disconnected instance: %v", err)
	}
	status, err := restarted.ReadQRDeleteReceipt(ctx, id, LegacyQRDeleteOperationID(id), owner, "")
	if err != nil || !status.UnlinkPending {
		t.Fatalf("the deletion receipt hid the outstanding logout cleanup: %v", err)
	}
	if err := restarted.CompleteQRUnlink(ctx, job); err != nil {
		t.Fatal(err)
	}
	if job, err := restarted.ClaimQRUnlink(ctx, owner, time.Now().Add(2*time.Minute)); err != nil || job != nil {
		t.Fatalf("the completed cleanup was left pending: %+v, %v", job, err)
	}
	status, err = restarted.ReadQRDeleteReceipt(ctx, id, LegacyQRDeleteOperationID(id), owner, "")
	if err != nil || status.UnlinkPending {
		t.Fatalf("the deletion receipt did not reflect completion of the earlier cleanup: %v", err)
	}
}

func TestUnnamedLegacyHostCanRetireRestoredInstanceAndClaimLogoutCleanup(t *testing.T) {
	db := openQRPostgresTestDB(t, "unnamed_legacy_"+uuid.NewString()[:8])
	repo := NewInstanceRepository(db)
	ctx := t.Context()
	id, savedOwner := uuid.NewString(), uuid.NewString()
	jid := id + ":42@s.whatsapp.net"
	legacy := instance_model.Instance{Id: id, Name: id, Token: id, Jid: jid, ClientName: savedOwner, Connected: true}
	if _, err := repo.Create(legacy); err != nil {
		t.Fatal(err)
	}
	if owner, err := repo.UpdateLoggedOut(id, jid, "confirmed logout", "", instance_model.QRUnlinkCredential{
		Fingerprint: strings.Repeat("c", 64),
	}); err != nil || owner != "" {
		t.Fatalf("logout cleanup was assigned away from the executing host: owner=%q err=%v", owner, err)
	}
	restarted := NewInstanceRepository(db)
	job, err := restarted.ClaimQRUnlink(ctx, "", time.Now().Add(time.Second))
	if err != nil || job == nil || job.InstanceID != id || job.UnlinkCompletedAt == nil || job.UnlinkJID == nil || *job.UnlinkJID != jid {
		t.Fatalf("unnamed restart could not claim its logout work: %+v %v", job, err)
	}
	loggedOut, err := restarted.GetInstanceByID(id)
	if err != nil || loggedOut.LegacyLogoutReceiptID == nil || loggedOut.LegacyLogoutReceiptID.String() != job.OperationID {
		t.Fatalf("the instance lost the exact logout receipt: %v", err)
	}
	if outcome, _, err := restarted.Delete(ctx, loggedOut, "", nil); err != nil || outcome != QRDeleted {
		t.Fatalf("the unnamed host lost delete access after confirmed logout: %q %v", outcome, err)
	}
	receipt, err := restarted.ReadQRDeleteReceipt(ctx, id, LegacyQRDeleteOperationID(id), "", "")
	if err != nil || !receipt.UnlinkPending {
		t.Fatalf("the delete receipt hid the earlier cleanup: %+v %v", receipt, err)
	}
	restoredID := uuid.NewString()
	restored, err := repo.Create(instance_model.Instance{
		Id: restoredID, Name: restoredID, Token: restoredID, Jid: restoredID + ":43@s.whatsapp.net",
		ClientName: savedOwner, Connected: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := restarted.Delete(ctx, restored, "", func(context.Context, string) (instance_model.QRUnlinkCredential, error) {
		return instance_model.QRUnlinkCredential{}, nil
	}); !errors.Is(err, ErrQRPairingCredentialUncertain) {
		t.Fatalf("an unnamed host retired a session without its exact credential: %v", err)
	}
	if outcome, _, err := restarted.Delete(ctx, restored, "", func(_ context.Context, requested string) (instance_model.QRUnlinkCredential, error) {
		if requested != restored.Jid {
			return instance_model.QRUnlinkCredential{}, ErrQRPairingCredentialUncertain
		}
		return instance_model.QRUnlinkCredential{Fingerprint: strings.Repeat("d", 64)}, nil
	}); err != nil || outcome != QRDeleted {
		t.Fatalf("legacy deletion of the restored instance failed: %q %v", outcome, err)
	}
	receipt, err = restarted.ReadQRDeleteReceipt(ctx, restoredID, LegacyQRDeleteOperationID(restoredID), "", "")
	if err != nil || !receipt.UnlinkPending {
		t.Fatalf("legacy deletion hid its pending work from the executing host: %+v %v", receipt, err)
	}
}

func TestConfirmedLogoutClearsAnExactRecoveredLegacyWrite(t *testing.T) {
	repo := NewInstanceRepository(newQRPostgresTestDB(t))
	ctx := t.Context()
	id, owner := uuid.NewString(), uuid.NewString()
	jid := id + ":42@s.whatsapp.net"
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: owner}); err != nil {
		t.Fatal(err)
	}
	store, generation := uuid.New(), uuid.New()
	checkpoint := instance_model.QRPairingCheckpoint{AttemptID: uuid.NewString(), LegacyWrite: true,
		AuthStoreID: &store, AuthGeneration: &generation, CredentialFingerprint: strings.Repeat("c", 64)}
	if err := repo.ReserveQRPairing(ctx, id, owner, "", jid, checkpoint.AttemptID); err != nil {
		t.Fatal(err)
	}
	if err := repo.BeginQRPairingReceipt(ctx, id, owner, jid, checkpoint, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := repo.ResolveQRPairingReservation(ctx, id, owner, jid, checkpoint.AttemptID,
		func(context.Context, instance_model.QRPairingCheckpoint) (bool, error) { return true, nil }); err != nil {
		t.Fatal(err)
	}
	reason := events.ConnectFailureLoggedOut.String()
	credential := instance_model.QRUnlinkCredential{Fingerprint: checkpoint.CredentialFingerprint, AuthStore: store.String() + ":" + generation.String()}
	wrong := credential
	wrong.Fingerprint = strings.Repeat("d", 64)
	if _, err := repo.UpdateLoggedOut(id, jid, reason, owner, wrong); !errors.Is(err, ErrQRPairingCredentialUncertain) {
		t.Fatalf("a replacement credential cleared the pending assignment: %v", err)
	}
	if _, err := repo.UpdateLoggedOut(id, jid, "", owner, credential); !errors.Is(err, ErrQRPairingCredentialUncertain) {
		t.Fatalf("an unconfirmed logout cleared the pending assignment: %v", err)
	}
	if _, err := repo.UpdateLoggedOut(id, jid, reason, owner, credential); err != nil {
		t.Fatal(err)
	}
	if instance, err := repo.GetInstanceByID(id); err != nil || instance.PendingPairingJID != nil || instance.PendingPairingCheckpoint != nil {
		t.Fatalf("the confirmed logout left the legacy write pending: %v", err)
	}
}
