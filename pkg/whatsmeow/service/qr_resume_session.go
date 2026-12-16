package whatsmeow_service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	event_types "github.com/evolution-foundation/evolution-go/pkg/internal/event_types"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"gorm.io/gorm"
)

func (w *whatsmeowService) CheckQRSession(ctx context.Context, instanceID, expectedTarget string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	current, err := w.instanceRepository.GetInstanceByIDContext(ctx, instanceID)
	if err != nil {
		return false, err
	}
	if qrResumeTarget(current.Jid, current.Webhook) != expectedTarget {
		return false, instance_repository.ErrInstanceWebhookConflict
	}
	current, savedFingerprint, err := w.qualifySavedQRSession(ctx, current, current.Jid, true)
	if err != nil {
		return false, err
	}
	fingerprint, stillCurrent := w.SnapshotAuthenticatedSession(ctx, instanceID, current.Jid)
	if fingerprint == "" || fingerprint != savedFingerprint {
		return false, nil
	}
	if live := w.myClientPointer.Get(instanceID); live != nil {
		settings := live.deliverySettings.Load()
		if settings != nil && settings.Webhook == current.Webhook &&
			hasQRMessageSubscription(settings) && w.hasQRWebhookDelivery(settings) &&
			receiptDeliveryReady(live.run, current.HasQRAuthProof()) && stillCurrent() {
			return true, nil
		}
	}
	return false, nil
}

func qrResumeTarget(jid, callback string) string {
	digest := sha256.Sum256([]byte(jid + "\n" + callback))
	return hex.EncodeToString(digest[:])
}

func receiptDeliveryReady(run *clientRun, receiptBacked bool) bool {
	if run == nil || run.receiptSession == nil {
		return !receiptBacked
	}
	select {
	case <-run.receiptSession.ready:
		return !run.receiptSession.historyRevoked.Load()
	default:
		return false
	}
}

// qualifySavedQRSession runs after any previous worker has retired. At that
// point its late logout writes are visible and the caller still holds lifecycle.
func (w *whatsmeowService) qualifySavedQRSession(ctx context.Context, expected *instance_model.Instance, jid string, requireMessages bool) (*instance_model.Instance, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	current, err := w.instanceRepository.GetInstanceByIDContext(ctx, expected.Id)
	if err != nil {
		return nil, "", err
	}
	if strings.TrimSpace(w.config.ClientName) == "" || current.ClientName != w.config.ClientName ||
		!canResumeQRSession(current, jid) || requireMessages && !w.hasQRWebhookDelivery(current) {
		return nil, "", ErrQRSessionUnavailable
	}
	if current.Webhook != expected.Webhook {
		return nil, "", instance_repository.ErrInstanceWebhookConflict
	}
	if current.Events != expected.Events || current.Proxy != expected.Proxy {
		return nil, "", ErrQRPairingPending
	}
	if w.config.QRReceiptSchemasUnavailable && w.usesReceiptStore(current) {
		return nil, "", ErrQRPairingPending
	}
	var device *store.Device
	if !current.HasQRAuthProof() && w.config.PostgresAuthDB == "" && w.exPath != "" {
		var reader *qrauth.DeviceStore
		reader, err = w.openUnlinkDeviceStore(ctx)
		if err == nil {
			defer reader.Close()
			device, err = w.readLegacyQRSessionDevice(ctx, reader, current, true)
		} else if !strings.ContainsAny(w.exPath, "?#%") {
			if _, statErr := os.Stat(filepath.Join(w.exPath, "dbdata", "main.db")); errors.Is(statErr, os.ErrNotExist) {
				return nil, "", ErrQRSessionUnavailable
			}
		}
	} else {
		var container *qrauth.DeviceStore
		container, err = w.openCredentialStore(ctx, w.usesReceiptStore(current))
		if err == nil {
			if current.HasQRAuthProof() {
				device, err = w.restoreReceiptDevice(ctx, container, current)
			} else {
				device, err = w.readLegacyQRSessionDevice(ctx, container, current, false)
			}
		}
	}
	if err != nil {
		if errors.Is(err, qrauth.ErrPairingProof) || errors.Is(err, qrauth.ErrHistoryRevoked) ||
			errors.Is(err, instance_repository.ErrQRPairingCredentialUncertain) ||
			errors.Is(err, instance_repository.ErrQRHistoryRevoked) ||
			errors.Is(err, instance_repository.ErrQRCommandConflict) ||
			errors.Is(err, instance_repository.ErrQRDeviceUnlinkPending) || errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, "", ErrQRSessionUnavailable
		}
		return nil, "", err
	}
	if device == nil || device.GetJID().String() != jid {
		return nil, "", ErrQRSessionUnavailable
	}
	return current, qrauth.Fingerprint(device), nil
}

func (w *whatsmeowService) readLegacyQRSessionDevice(ctx context.Context, container *qrauth.DeviceStore, instance *instance_model.Instance, retryContention bool) (*store.Device, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	address, err := types.ParseJID(instance.Jid)
	if err != nil || address.IsEmpty() || address.Device == 0 {
		return nil, ErrQRSessionUnavailable
	}
	var device *store.Device
	err = w.instanceRepository.WithQRLegacyDevice(ctx, instance, func() error {
		var readErr error
		if retryContention {
			device, readErr = container.GetUnlinkDevice(ctx, address)
		} else {
			device, readErr = container.GetDevice(ctx, address)
		}
		return readErr
	})
	return device, err
}

func (run *clientRun) resumeLiveness(ctx context.Context) (live, observed bool) {
	if ctx.Err() != nil {
		return false, false
	}
	if run.ctx.Err() != nil || run.qrEnding.Load() || run.remoteLogout.Load() {
		return false, true
	}
	if !run.connectFinished.Load() {
		return true, true
	}
	return run.probeSocket(ctx, run.socket.Load())
}

func (w *whatsmeowService) hasQRWebhookDelivery(instance *instance_model.Instance) bool {
	if (instance.RabbitmqEnable == "enabled" || instance.RabbitmqEnable == "true") &&
		strings.TrimSpace(w.config.AmqpUrl) == "" {
		return false
	}
	callback, err := url.Parse(instance.Webhook)
	return err == nil && (callback.Scheme == "https" || callback.Scheme == "http") &&
		callback.Hostname() != "" && callback.User == nil &&
		(instance.Events == "" || hasQRMessageSubscription(instance)) &&
		webhook_producer.AcceptsSavedCallback(w.config.WebhookSigningOrigin, w.config.WebhookSigningSecret,
			w.config.WebhookSigningPreviousSecret, instance.Id, callback)
}

func (w *whatsmeowService) prepareSavedQRSession(ctx context.Context, cd *ClientData) error {
	current, fingerprint, err := w.qualifySavedQRSession(ctx, cd.Instance, cd.resumeJID, cd.resumeWithMessages)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if fingerprint == "" || (cd.resumeCredentialFingerprint != "" && fingerprint != cd.resumeCredentialFingerprint) {
		return ErrQRSessionUnavailable
	}
	if cd.resumeWithMessages && current.Events == "" {
		if err := w.instanceRepository.RestoreQRMessageSubscription(ctx, current); err != nil {
			return err
		}
		updated := *current
		updated.Events = event_types.MESSAGE
		current = &updated
		cd.Subscriptions = []string{event_types.MESSAGE}
	}
	cd.resumeCredentialFingerprint = fingerprint
	cd.Instance = current
	return ctx.Err()
}
