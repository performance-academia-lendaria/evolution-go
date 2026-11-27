package whatsmeow_service

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/evolution-foundation/evolution-go/pkg/utils"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func (w *whatsmeowService) openCredentialStore(ctx context.Context, receipts bool) (*qrauth.DeviceStore, error) {
	dialect, dsn := qrauth.DeviceStoreConnection(w.config.PostgresAuthDB, w.exPath)
	receiptPostgres := receipts && dialect == "postgres"
	if receipts && dialect == "sqlite" {
		dsn = qrauth.ReceiptSQLiteStoreDSN(w.exPath)
	}
	return w.deviceStore.get(ctx, receipts, func() (*qrauth.DeviceStore, error) {
		var logger waLog.Logger
		if w.config.WaDebug != "" {
			logger = waLog.Stdout("Database", w.config.WaDebug, true)
		}
		var db *sql.DB
		if receiptPostgres {
			connector, err := qrauth.ReceiptPostgresConnector(dsn)
			if err != nil {
				return nil, err
			}
			db = sql.OpenDB(connector)
		} else {
			var err error
			db, err = sql.Open(dialect, dsn)
			if err != nil {
				return nil, err
			}
		}
		devices, err := qrauth.NewDeviceStore(ctx, db, dialect, logger)
		if err != nil {
			_ = db.Close()
		}
		return devices, err
	})
}

func (w *whatsmeowService) ResumeQRUnlinks(ctx context.Context, owner string) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		if WAVersionReady() && ctx.Err() == nil {
			claimCtx, cancel := context.WithTimeout(ctx, time.Second)
			job, err := w.instanceRepository.ClaimQRUnlink(claimCtx, owner, time.Now().UTC())
			cancel()
			if err != nil {
				w.loggerWrapper.GetLogger(owner).LogWarn("Could not check pending device unlinks")
			} else if job != nil {
				w.resumeQRUnlink(ctx, job)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *whatsmeowService) resumeQRUnlink(ctx context.Context, job *instance_model.QRCommand) {
	if job.UnlinkJID == nil || !w.lifecycles.TryLock(job.InstanceID) {
		return
	}
	defer w.lifecycles.Unlock(job.InstanceID)

	attempt, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	if err := w.unlinkStoredDevice(attempt, job); err != nil {
		w.loggerWrapper.GetLogger(job.InstanceID).LogWarn("[%s] Saved device unlink still pending", job.InstanceID)
		return
	}
	if err := w.instanceRepository.CompleteQRUnlink(attempt, job); err != nil {
		w.loggerWrapper.GetLogger(job.InstanceID).LogWarn("[%s] Could not confirm device unlink", job.InstanceID)
	}
}

func (w *whatsmeowService) effectiveProxy(proxy ProxyConfig) ProxyConfig {
	if proxy.Host == "" {
		proxy.Host = w.config.ProxyHost
	}
	if proxy.Port == "" {
		proxy.Port = w.config.ProxyPort
	}
	if proxy.Protocol == "" {
		proxy.Protocol = w.config.ProxyProtocol
	}
	if proxy.Username == "" {
		proxy.Username = w.config.ProxyUsername
	}
	if proxy.Password == "" {
		proxy.Password = w.config.ProxyPassword
	}
	return proxy
}

func (w *whatsmeowService) openUnlinkDeviceStore(ctx context.Context) (*qrauth.DeviceStore, error) {
	if err := w.deviceStore.lock(ctx); err != nil {
		return nil, err
	}
	defer w.deviceStore.unlock()
	container, err := qrauth.OpenDeviceStoreForUnlink(w.config.PostgresAuthDB, w.exPath)
	if err != nil {
		return nil, err
	}
	if err := container.Upgrade(ctx); err != nil {
		container.Close()
		return nil, err
	}
	return container, nil
}

func (w *whatsmeowService) QRUnlinkCredentialFingerprint(ctx context.Context, savedJID string) (string, error) {
	jid, ok := utils.ParseJID(savedJID)
	if !ok || jid.Device == 0 {
		return "", qrauth.ErrPairingProof
	}
	container, err := w.openUnlinkDeviceStore(ctx)
	if err != nil {
		return "", err
	}
	defer container.Close()
	device, err := container.GetDevice(ctx, jid)
	if err != nil || device == nil {
		return "", err
	}
	fingerprint := qrauth.Fingerprint(device)
	if fingerprint == "" {
		return "", qrauth.ErrPairingProof
	}
	return fingerprint, nil
}

func (w *whatsmeowService) unlinkStoredDevice(ctx context.Context, job *instance_model.QRCommand) error {
	if job.UnlinkJID == nil || job.UnlinkCredentialFingerprint == nil || *job.UnlinkCredentialFingerprint == "" {
		return qrauth.ErrPairingProof
	}
	jid, ok := utils.ParseJID(*job.UnlinkJID)
	if !ok || jid.Device == 0 {
		return errors.New("invalid saved companion device")
	}
	assigned, err := w.instanceRepository.IsQRDeviceAssigned(ctx, jid.String())
	if err != nil || assigned {
		return errors.New("companion device assignment not confirmed absent")
	}
	container, err := w.openUnlinkDeviceStore(ctx)
	if err != nil {
		return err
	}
	defer container.Close()
	loadCredential := func() (*store.Device, error) {
		device, err := container.GetDevice(ctx, jid)
		if err == nil && qrauth.Fingerprint(device) != *job.UnlinkCredentialFingerprint {
			return nil, nil
		}
		return device, err
	}
	eraseCredential := func() error {
		device, err := loadCredential()
		if err != nil || device == nil {
			return err
		}
		return container.DeleteDevice(ctx, device)
	}
	if job.UnlinkCompletedAt != nil {
		return eraseCredential()
	}
	device, err := loadCredential()
	if err != nil {
		return err
	}
	if device == nil {
		return qrauth.ErrPairingProof
	}
	acknowledge := func(ctx context.Context) error {
		save, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		return w.instanceRepository.AcknowledgeQRUnlink(save, job)
	}
	eraseAfterAcknowledgement := func() error {
		if err := acknowledge(ctx); err != nil {
			return err
		}
		return eraseCredential()
	}
	// This dedicated client also emits LoggedOut for locks and bans. Leave
	// its durable credentials alone until we've classified the remote result.
	device.Container = retainedUnlinkStore{DeviceContainer: device.Container}
	client := whatsmeow.NewClient(device, nil)
	client.EnableAutoReconnect = false
	client.BackgroundEventCtx = ctx
	var proxy ProxyConfig
	if job.UnlinkProxy != nil {
		if err := json.Unmarshal([]byte(*job.UnlinkProxy), &proxy); err != nil {
			return err
		}
	}
	proxy = w.effectiveProxy(proxy)
	if proxy.Host != "" {
		address, err := utils.BuildProxyAddress(proxy.Protocol, proxy.Host, proxy.Port, proxy.Username, proxy.Password)
		if err == nil {
			err = client.SetProxyAddress(address)
		}
		if err != nil && proxy.Required {
			return err
		}
	}

	authenticated := make(chan struct{}, 1)
	loggedOut := make(chan bool, 1)
	client.AddEventHandler(func(event any) {
		switch event := event.(type) {
		case *events.Connected:
			select {
			case authenticated <- struct{}{}:
			default:
			}
		case *events.LoggedOut:
			select {
			case loggedOut <- (event.Reason == events.ConnectFailureLoggedOut):
			default:
			}
		}
	})
	defer client.Disconnect()
	err = client.ConnectContext(ctx)
	if err != nil && !proxy.Required && strings.Contains(err.Error(), "username/password authentication failed") {
		client.SetProxy(nil)
		err = client.ConnectContext(ctx)
	}
	if err != nil {
		return err
	}
	select {
	case revoked := <-loggedOut:
		if !revoked {
			return errors.New("WhatsApp did not confirm companion revocation")
		}
		client.Disconnect()
		return eraseAfterAcknowledgement()
	case <-ctx.Done():
		return ctx.Err()
	case <-authenticated:
	}
	assigned, err = w.instanceRepository.IsQRDeviceAssigned(ctx, jid.String())
	if err != nil || assigned {
		return errors.New("companion device assignment changed")
	}
	if saved, err := loadCredential(); err != nil {
		return err
	} else if saved == nil {
		return qrauth.ErrPairingProof
	}
	if err := client.Logout(ctx); err != nil {
		return err
	}
	return eraseAfterAcknowledgement()
}

type retainedUnlinkStore struct{ store.DeviceContainer }

func (retainedUnlinkStore) DeleteDevice(context.Context, *store.Device) error { return nil }

type confirmedLogoutStore struct {
	store.DeviceContainer
	beforeDelete func(context.Context, *store.Device) error
	putDevice    func(context.Context, *store.Device) error
	deleteDevice func(context.Context, *store.Device) error
}

type legacyLogoutCleanupKey struct{}

func (s confirmedLogoutStore) PutDevice(ctx context.Context, device *store.Device) error {
	put := s.putDevice
	if put == nil {
		put = s.DeviceContainer.PutDevice
	}
	err := put(ctx, device)
	// sqlstore replaces the container when it initializes a new device.
	if _, wrapped := device.Container.(confirmedLogoutStore); !wrapped {
		device.Container = s
	}
	return err
}

func (s confirmedLogoutStore) DeleteDevice(ctx context.Context, device *store.Device) error {
	if err := s.beforeDelete(ctx, device); err != nil {
		return err
	}
	deleteDevice := s.deleteDevice
	if deleteDevice == nil {
		deleteDevice = s.DeviceContainer.DeleteDevice
	}
	if ctx.Value(legacyLogoutCleanupKey{}) == true {
		// An explicit SDK Logout reaches DeleteDevice only after remote
		// acknowledgement. Give the local deletion its own budget.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		return deleteDevice(cleanupCtx, device)
	}
	return deleteDevice(ctx, device)
}
