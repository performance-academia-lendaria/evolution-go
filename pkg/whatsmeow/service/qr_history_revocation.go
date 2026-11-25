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
	reason string
}

type historyRevocationKey struct {
	instance uuid.UUID
	proof    qrauth.PairingAttempt
}

func (mycli *MyClient) recordRevokedReceiptHistory(event *events.LoggedOut) (bool, error) {
	if event.Reason != events.ConnectFailureLoggedOut {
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

	// Persist even if the socket shut down or an existing history attempt
	// is waiting on the auth database. New history work sees the flag and
	// the database fence serializes this receipt with history intake.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(run.ctx), 8*time.Second)
	defer cancel()
	job := instance_model.QRHistoryRevocation{
		InstanceID: id, AuthStoreID: proof.StoreID, AuthGeneration: proof.Generation,
		JID: proof.JID.String(), CredentialFingerprint: proof.Fingerprint, ClientName: mycli.config.ClientName,
	}
	reason := event.Reason.String()
	current, err := mycli.instanceRepository.RecordQRHistoryRevocation(ctx, job, reason)
	if err == nil {
		return current, nil
	}
	if w, ok := mycli.service.(*whatsmeowService); ok {
		w.deferredHistoryRevocations.LoadOrStore(historyRevocationKey{id, proof}, deferredHistoryRevocation{job, reason})
	}
	if errors.Is(err, instance_repository.ErrQRHistoryRevocationSchema) && run.pairingDevices != nil {
		// Before the instance migration, preserve the exact cleanup with
		// the auth store available. History publication is closed without
		// the instance ledger.
		fallback, stop := context.WithTimeout(context.WithoutCancel(run.ctx), historyDatabaseTimeout)
		defer stop()
		if purgeErr := run.pairingDevices.HistoryQueue(id, proof).PurgeRevoked(fallback); purgeErr != nil {
			return false, errors.Join(err, purgeErr)
		}
		status, finish := context.WithTimeout(context.WithoutCancel(run.ctx), historyDatabaseTimeout)
		defer finish()
		current, statusErr := mycli.instanceRepository.MarkQRHistoryRevocationOffline(status, job, reason)
		return current, errors.Join(err, statusErr)
	}
	return false, err
}

func (w *whatsmeowService) retryDeferredHistoryRevocations(ctx context.Context) {
	w.deferredHistoryRevocations.Range(func(key, value any) bool {
		if ctx.Err() != nil {
			return false
		}
		pending := value.(deferredHistoryRevocation)
		save, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
		_, err := w.instanceRepository.RecordQRHistoryRevocation(save, pending.QRHistoryRevocation, pending.reason)
		cancel()
		if err == nil {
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
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		w.retryDeferredHistoryRevocations(ctx)
		if err := w.resumeQRHistoryRevocation(ctx, owner); err != nil && ctx.Err() == nil {
			w.loggerWrapper.GetLogger(owner).LogWarn("QR history revocation cleanup remains pending")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *whatsmeowService) resumeQRHistoryRevocation(ctx context.Context, owner string) error {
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
	devices, err := w.openCredentialStore(cleanup, true)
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
