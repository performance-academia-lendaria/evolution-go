package whatsmeow_service

import (
	"context"
	"strings"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func (mycli *MyClient) recordRevokedReceiptHistory(event *events.LoggedOut) error {
	if event.Reason != events.ConnectFailureLoggedOut {
		return nil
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
		return nil
	}
	session.historyRevoked.Store(true)
	session.mu.Unlock()
	id, err := uuid.Parse(mycli.userID)
	if err != nil {
		return err
	}

	// Persist even if the socket shut down or an existing history attempt
	// is waiting on the auth database. New history work sees the flag and
	// the database fence serializes this receipt with history intake.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(run.ctx), 8*time.Second)
	defer cancel()
	return mycli.instanceRepository.RecordQRHistoryRevocation(ctx, &instance_model.QRHistoryRevocation{
		InstanceID: id, AuthStoreID: proof.StoreID, AuthGeneration: proof.Generation,
		JID: proof.JID.String(), CredentialFingerprint: proof.Fingerprint, ClientName: mycli.config.ClientName,
	}, event.Reason.String())
}

func (w *whatsmeowService) ResumeQRHistoryRevocations(ctx context.Context) {
	owner := w.config.ClientName
	if strings.TrimSpace(owner) == "" {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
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
