package whatsmeow_service

import (
	"context"
	"errors"
	"strings"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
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

// Reserve time for the bounded intent write and transaction setup before the former eight-second proof budget.
const historyRevocationSaveTimeout = 12 * time.Second

func (mycli *MyClient) recordRevokedReceiptHistory(event *events.LoggedOut, dispatch func() bool) (bool, error) {
	if event.Reason != historyRevocationReason {
		return dispatch(), nil
	}
	run := mycli.run
	session := run.receiptSession
	session.mu.Lock()
	proof := session.historyProof
	if session.history == nil && session.restored != nil {
		proof = *session.restored
	}
	if proof.Fingerprint == "" && session.savedPairing != nil {
		proof = *session.savedPairing
	}
	if proof.Fingerprint == "" {
		session.mu.Unlock()
		return dispatch(), nil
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
		OnConnect: &event.OnConnect, NotifyLogout: true,
	}}
	if run.pairingDevices != nil {
		job.queue = run.pairingDevices.HistoryQueue(id, proof)
	}
	handedOff, err := persistHistoryRevocation(context.WithoutCancel(run.ctx), mycli.instanceRepository, job)
	if !handedOff {
		if w, ok := mycli.service.(*whatsmeowService); ok {
			w.deferredHistoryRevocations.LoadOrStore(historyRevocationKey{id, proof}, job)
		}
	}
	return false, err
}

func persistHistoryRevocation(ctx context.Context, repo instance_repository.InstanceRepository, job deferredHistoryRevocation) (bool, error) {
	var authErr error
	var metadataSaved bool
	var proofSaved bool
	if job.queue != nil {
		save, cancel := context.WithTimeout(ctx, historyDeliveryTimeout+2*historyDatabaseTimeout)
		// Start with the auth transaction so a stalled instance connection
		// cannot delay recording the exact proof.
		if job.NotifyLogout {
			metadataSaved, authErr = job.queue.RecordRevocation(save, job.ClientName, job.OnConnect)
		} else {
			authErr = job.queue.RecordHandledRevocation(save, job.ClientName, job.OnConnect)
		}
		cancel()
		proofSaved = authErr == nil
		if proofSaved && job.NotifyLogout {
			purge, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
			// The durable workers can retry a failed purge independently.
			_ = job.queue.PurgeRevoked(purge)
			cancel()
		}
	}
	reason := historyRevocationReason.String()
	save, cancel := context.WithTimeout(ctx, historyRevocationSaveTimeout)
	job.AuthNoticeRetained = metadataSaved
	_, err := repo.RecordQRHistoryRevocation(save, job.QRHistoryRevocation, reason)
	cancel()
	if err == nil {
		return true, nil
	}
	missingProof := errors.Is(err, instance_repository.ErrQRHistoryRevocationSchema)
	missingNotice := errors.Is(err, instance_repository.ErrQRLogoutNotificationSchema)
	if !job.NotifyLogout || (!missingProof && !missingNotice) {
		return metadataSaved, errors.Join(err, authErr)
	}
	// A live publisher can admit a message and die before sending it. Keep
	// the notice replayable until the ordinary outbox records its delivery.
	retained := metadataSaved
	if !retained {
		stage, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
		stageErr := repo.RecordQRLogoutFallback(stage, job.QRHistoryRevocation)
		stop()
		retained = stageErr == nil
		err = errors.Join(err, stageErr)
	}
	if missingProof {
		if job.queue != nil && !proofSaved {
			purge, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
			err = errors.Join(err, job.queue.PurgeRevoked(purge))
			stop()
		}
		status, finish := context.WithTimeout(ctx, historyDatabaseTimeout)
		_, statusErr := repo.MarkQRHistoryRevocationOffline(status, job.QRHistoryRevocation, reason)
		finish()
		err = errors.Join(err, statusErr)
	}
	return retained, errors.Join(err, authErr)
}

func (w *whatsmeowService) retryDeferredHistoryRevocations(ctx context.Context) {
	w.deferredHistoryRevocations.Range(func(key, value any) bool {
		if ctx.Err() != nil {
			return false
		}
		pending := value.(deferredHistoryRevocation)
		handedOff, _ := persistHistoryRevocation(ctx, w.instanceRepository, pending)
		if handedOff {
			w.deferredHistoryRevocations.CompareAndDelete(key, value)
		}
		return true
	})
}

func (w *whatsmeowService) ResumeQRHistoryRevocations(ctx context.Context) {
	owner := w.config.ClientName
	if strings.TrimSpace(owner) == "" {
		return
	}
	if !w.config.QRReceiptSchemasUnavailable {
		go w.resumeQRLogoutNotifications(ctx, owner)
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

func (w *whatsmeowService) resumeQRLogoutFallbacks(ctx context.Context, owner string, stopClaims <-chan struct{}) error {
	read, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
	pending, err := w.instanceRepository.PendingQRLogoutFallbacks(read, owner)
	stop()
	if err != nil {
		return err
	}
	var failures error
	for _, marker := range pending {
		select {
		case <-stopClaims:
			return failures
		default:
		}
		if ctx.Err() != nil {
			return errors.Join(failures, ctx.Err())
		}
		job := marker.Revocation()
		save, cancel := context.WithTimeout(ctx, historyRevocationSaveTimeout)
		_, err := w.instanceRepository.RecordQRHistoryRevocation(save, job, historyRevocationReason.String())
		cancel()
		if err == nil {
			check, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
			var scheduled bool
			scheduled, err = w.instanceRepository.HasScheduledQRLogoutNotification(check, job)
			stop()
			if err == nil && !scheduled {
				continue
			}
		}
		if err == nil {
			clear, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
			err = w.instanceRepository.ClearQRLogoutFallback(clear, job)
			stop()
		}
		failures = errors.Join(failures, err)
	}
	return failures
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
		OnConnect: job.OnConnect, NotifyLogout: !w.config.QRReceiptSchemasUnavailable, AuthNoticeRetained: true,
	}
	reason := historyRevocationReason.String()
	save, cancel := context.WithTimeout(ctx, historyRevocationSaveTimeout)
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
	if !revocation.NotifyLogout {
		// Keep the auth entry available for delivery after the cutover.
		return purgeErr
	}
	check, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
	scheduled, err := w.instanceRepository.HasScheduledQRLogoutNotification(check, revocation)
	cancel()
	if err != nil || !scheduled {
		// A rollback worker can replay the auth copy while the instance intent
		// is still waiting to become a scheduled notification.
		return errors.Join(err, purgeErr)
	}
	// The instance ledger now owns cleanup and notification independently.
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
	if err := queue.CleanupRevoked(cleanup); err != nil {
		return err
	}
	save, finish := context.WithTimeout(ctx, historyDatabaseTimeout)
	defer finish()
	return w.instanceRepository.CompleteQRHistoryRevocation(save, job)
}
