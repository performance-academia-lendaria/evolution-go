package whatsmeow_service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"gorm.io/gorm"
)

type deferredHistoryRevocation struct {
	instance_model.QRHistoryRevocation
	queue *qrauth.HistoryQueue
}

type historyRevocationKey struct {
	instance uuid.UUID
	proof    qrauth.PairingAttempt
}

const historyRevocationReason = events.ConnectFailureLoggedOut

func (mycli *MyClient) recordRevokedReceiptHistory(event *events.LoggedOut) (bool, error) {
	if event.Reason != historyRevocationReason {
		return true, nil
	}
	run := mycli.run
	session := run.receiptSession
	session.mu.Lock()
	proof := session.historyProof
	if session.history == nil && session.restored != nil {
		proof = *session.restored
	}
	if proof.Fingerprint == "" {
		session.mu.Unlock()
		return true, nil
	}
	session.historyRevoked.Store(true)
	session.mu.Unlock()
	id, err := uuid.Parse(mycli.userID)
	if err != nil {
		return false, err
	}

	// Either store can preserve the revocation independently of the socket.
	job := deferredHistoryRevocation{QRHistoryRevocation: instance_model.QRHistoryRevocation{
		InstanceID: id, AuthStoreID: proof.StoreID, AuthGeneration: proof.Generation,
		JID: proof.JID.String(), CredentialFingerprint: proof.Fingerprint, ClientName: mycli.config.ClientName,
	}}
	if run.pairingDevices != nil {
		job.queue = run.pairingDevices.HistoryQueue(id, proof)
	}
	current, durable, err := persistHistoryRevocation(context.WithoutCancel(run.ctx), mycli.instanceRepository, job, 8*time.Second)
	if !durable {
		if w, ok := mycli.service.(*whatsmeowService); ok {
			w.deferredHistoryRevocations.LoadOrStore(historyRevocationKey{id, proof}, job)
		}
	}
	return current, err
}

func persistHistoryRevocation(ctx context.Context, repo instance_repository.InstanceRepository, job deferredHistoryRevocation, instanceTimeout time.Duration) (current, durable bool, err error) {
	var authErr error
	if job.queue != nil {
		save, cancel := context.WithTimeout(ctx, historyDeliveryTimeout+2*historyDatabaseTimeout)
		// Start with the auth transaction so a stalled instance connection
		// cannot delay recording the exact proof.
		authErr = job.queue.RecordRevocation(save, job.ClientName)
		cancel()
		durable = authErr == nil
		if durable {
			purge, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
			// The durable workers can retry a failed purge independently of
			// this socket. Never undo a recorded proof after an I/O error.
			_ = job.queue.PurgeRevoked(purge)
			cancel()
		}
	}
	reason := historyRevocationReason.String()
	save, cancel := context.WithTimeout(ctx, instanceTimeout)
	current, err = repo.RecordQRHistoryRevocation(save, job.QRHistoryRevocation, reason)
	cancel()
	if err == nil {
		// The pending record owns notification when auth confirmed it.
		return current && !durable, true, nil
	}
	if job.queue != nil && errors.Is(err, instance_repository.ErrQRHistoryRevocationSchema) {
		if !durable {
			// Keep the exact legacy cleanup during a staggered migration.
			// The durable confirmation still needs to be retried.
			purge, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
			purgeErr := job.queue.PurgeRevoked(purge)
			cancel()
			if purgeErr != nil {
				return false, false, errors.Join(err, authErr, purgeErr)
			}
		}
		status, finish := context.WithTimeout(ctx, historyDatabaseTimeout)
		defer finish()
		current, statusErr := repo.MarkQRHistoryRevocationOffline(status, job.QRHistoryRevocation, reason)
		return current && !durable, durable, errors.Join(err, authErr, statusErr)
	}
	return false, durable, errors.Join(err, authErr)
}

func (w *whatsmeowService) retryDeferredHistoryRevocations(ctx context.Context) {
	w.deferredHistoryRevocations.Range(func(key, value any) bool {
		if ctx.Err() != nil {
			return false
		}
		pending := value.(deferredHistoryRevocation)
		current, durable, _ := persistHistoryRevocation(ctx, w.instanceRepository, pending, historyDatabaseTimeout)
		if current {
			_ = w.notifyRecoveredHistoryLogout(ctx, pending.QRHistoryRevocation)
		}
		if durable {
			w.deferredHistoryRevocations.Delete(key)
		}
		return true
	})
}

func (w *whatsmeowService) ResumeQRHistoryRevocations(ctx context.Context) {
	owner := w.config.ClientName
	if strings.TrimSpace(owner) == "" {
		return
	}
	auth, err := qrauth.OpenDeviceStoreForRevocation(w.config.PostgresAuthDB, w.exPath)
	if err != nil {
		w.loggerWrapper.GetLogger(owner).LogWarn("Could not configure QR history revocation reconciliation")
	} else {
		defer auth.Close()
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		w.retryDeferredHistoryRevocations(ctx)
		if auth != nil {
			if err := w.reconcileQRHistoryRevocation(ctx, auth, owner); err != nil && ctx.Err() == nil {
				w.loggerWrapper.GetLogger(owner).LogWarn("QR history revocation reconciliation remains pending")
			}
			if err := w.resumeQRHistoryRevocation(ctx, auth, owner); err != nil && ctx.Err() == nil {
				w.loggerWrapper.GetLogger(owner).LogWarn("QR history revocation cleanup remains pending")
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *whatsmeowService) reconcileQRHistoryRevocation(ctx context.Context, auth *qrauth.DeviceStore, owner string) error {
	claim, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
	job, err := auth.ClaimHistoryRevocation(claim, owner, 30*time.Second)
	cancel()
	if err != nil || job == nil {
		return err
	}
	purge, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
	purgeErr := auth.HistoryQueue(job.InstanceID, job.Proof).PurgeRevoked(purge)
	cancel()
	revocation := instance_model.QRHistoryRevocation{
		InstanceID: job.InstanceID, AuthStoreID: job.Proof.StoreID, AuthGeneration: job.Proof.Generation,
		JID: job.Proof.JID.String(), CredentialFingerprint: job.Proof.Fingerprint, ClientName: owner,
	}
	reason := historyRevocationReason.String()
	save, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
	_, err = w.instanceRepository.RecordQRHistoryRevocation(save, revocation, reason)
	cancel()
	if errors.Is(err, instance_repository.ErrQRHistoryRevocationSchema) {
		status, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
		var statusErr error
		_, statusErr = w.instanceRepository.MarkQRHistoryRevocationOffline(status, revocation, reason)
		cancel()
		err = errors.Join(err, statusErr)
	}
	if err != nil {
		return errors.Join(err, purgeErr)
	}
	if err := w.notifyRecoveredHistoryLogout(ctx, revocation); err != nil {
		return err
	}
	// The instance ledger now owns any remaining cleanup.
	ack, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
	defer cancel()
	return auth.CompleteHistoryRevocation(ack, job)
}

func (w *whatsmeowService) resumeQRHistoryRevocation(ctx context.Context, devices *qrauth.DeviceStore, owner string) error {
	claim, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
	job, err := w.instanceRepository.ClaimQRHistoryRevocation(claim, owner)
	stop()
	if err != nil || job == nil {
		return err
	}

	cleanup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	jid, err := types.ParseJID(job.JID)
	if err != nil {
		return err
	}
	queue := devices.HistoryQueue(job.InstanceID, qrauth.PairingAttempt{
		Identity: qrauth.Identity{StoreID: job.AuthStoreID, Generation: job.AuthGeneration},
		JID:      jid, Fingerprint: job.CredentialFingerprint,
	})
	if err := queue.PurgeRevoked(cleanup); err != nil {
		return err
	}
	save, finish := context.WithTimeout(ctx, historyDatabaseTimeout)
	defer finish()
	return w.instanceRepository.CompleteQRHistoryRevocation(save, job)
}

func (w *whatsmeowService) notifyRecoveredHistoryLogout(ctx context.Context, job instance_model.QRHistoryRevocation) error {
	read, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
	instance, err := w.instanceRepository.GetInstanceByIDContext(read, job.InstanceID.String())
	cancel()
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if instance == nil || instance.Connected || instance.PendingPairingJID != nil ||
		instance.ClientName != job.ClientName || instance.Jid != job.JID || instance.DisconnectReason != historyRevocationReason.String() ||
		instance.QRAuthStoreID == nil || *instance.QRAuthStoreID != job.AuthStoreID ||
		instance.QRAuthGeneration == nil || *instance.QRAuthGeneration != job.AuthGeneration ||
		instance.QRCredentialFingerprint == nil || *instance.QRCredentialFingerprint != job.CredentialFingerprint {
		return nil
	}
	if w.userInfoCache != nil {
		w.userInfoCache.Delete(instance.Token)
	}
	const event = "LoggedOut"
	payload, err := json.Marshal(map[string]any{
		"event": event, "instanceToken": instance.Token, "instanceId": instance.Id, "instanceName": instance.Name,
		"data": map[string]any{"Reason": historyRevocationReason, "reason": historyRevocationReason.String()},
	})
	if err != nil {
		return err
	}
	w.CallWebhook(instance, instance.Id+".loggedout", payload)
	if w.config.AmqpGlobalEnabled || w.config.NatsGlobalEnabled {
		w.SendToGlobalQueues(event, payload, instance.Id)
	}
	return nil
}
