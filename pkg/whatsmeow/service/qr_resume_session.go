package whatsmeow_service

import (
	"context"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// qualifySavedQRSession runs after any previous worker has retired. At that
// point its late logout writes are visible and the caller still holds lifecycle.
func (w *whatsmeowService) qualifySavedQRSession(ctx context.Context, expected *instance_model.Instance, jid string) (*instance_model.Instance, error) {
	current, err := w.instanceRepository.GetInstanceByID(expected.Id)
	if err != nil {
		return nil, err
	}
	if current.ClientName != w.config.ClientName || !canResumeQRSession(current, jid) {
		return nil, ErrQRSessionUnavailable
	}
	if current.Webhook != expected.Webhook {
		return nil, instance_repository.ErrInstanceWebhookConflict
	}
	if current.Events != expected.Events || current.Proxy != expected.Proxy {
		return nil, ErrQRPairingPending
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if w.config.QRReceiptSchemasUnavailable && w.usesReceiptStore(current) {
		return nil, ErrQRPairingPending
	}
	container, err := w.openCredentialStore(ctx, w.usesReceiptStore(current))
	if err != nil {
		return nil, err
	}
	var device *store.Device
	if current.HasQRAuthProof() {
		device, err = w.restoreReceiptDevice(ctx, container, current)
	} else {
		address, parseError := types.ParseJID(jid)
		if parseError != nil || address.IsEmpty() || address.Device == 0 {
			return nil, ErrQRSessionUnavailable
		}
		device, err = container.GetDevice(ctx, address)
	}
	if err != nil {
		return nil, err
	}
	if device == nil || device.GetJID().String() != jid {
		return nil, ErrQRSessionUnavailable
	}
	return current, nil
}
