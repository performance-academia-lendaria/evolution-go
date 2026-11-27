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
		if ctx.Err() == nil {
			claim := w.instanceRepository.ClaimQRUnlink
			if !WAVersionReady() {
				claim = w.instanceRepository.ClaimConfirmedQRUnlink
			}
			claimCtx, cancel := context.WithTimeout(ctx, time.Second)
			job, err := claim(claimCtx, owner, time.Now().UTC())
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

func (w *whatsmeowService) rotatedUnlinkProxy(proxy ProxyConfig) (ProxyConfig, bool) {
	cfg := w.config
	// Use new deployment credentials only for the same configured route
	// and login. A required proxy never falls back to a direct connection.
	if !proxy.Required || cfg.ProxyHost == "" || cfg.ProxyPort == "" ||
		!strings.EqualFold(strings.TrimSpace(cfg.ProxyHost), strings.TrimSpace(proxy.Host)) ||
		strings.TrimSpace(cfg.ProxyPort) != strings.TrimSpace(proxy.Port) ||
		utils.NormalizeProxyProtocol(cfg.ProxyProtocol, cfg.ProxyPort) != utils.NormalizeProxyProtocol(proxy.Protocol, proxy.Port) ||
		cfg.ProxyUsername == "" || cfg.ProxyUsername != proxy.Username ||
		cfg.ProxyPassword == "" || cfg.ProxyPassword == proxy.Password {
		return ProxyConfig{}, false
	}
	proxy.Password = cfg.ProxyPassword
	return proxy, true
}

func (w *whatsmeowService) openUnlinkDeviceStore(ctx context.Context) (*qrauth.DeviceStore, error) {
	if err := w.deviceStore.lock(ctx); err != nil {
		return nil, err
	}
	defer w.deviceStore.unlock()
	return qrauth.OpenDeviceStoreForUnlink(ctx, w.config.PostgresAuthDB, w.exPath)
}

func (w *whatsmeowService) QRUnlinkCredential(ctx context.Context, savedJID string) (instance_model.QRUnlinkCredential, error) {
	var credential instance_model.QRUnlinkCredential
	jid, ok := utils.ParseJID(savedJID)
	if !ok || jid.Device == 0 {
		return credential, qrauth.ErrPairingProof
	}
	container, err := w.openUnlinkDeviceStore(ctx)
	if err != nil {
		return credential, err
	}
	defer container.Close()
	device, err := container.GetUnlinkDevice(ctx, jid)
	if err != nil || device == nil {
		return credential, err
	}
	credential.Fingerprint = qrauth.Fingerprint(device)
	if credential.Fingerprint == "" {
		return credential, qrauth.ErrPairingProof
	}
	credential.AuthStore, err = container.UnlinkStoreIdentity(ctx)
	return credential, err
}

func (w *whatsmeowService) unlinkStoredDevice(ctx context.Context, job *instance_model.QRCommand) error {
	if job.UnlinkJID == nil || job.UnlinkCredentialFingerprint == nil || *job.UnlinkCredentialFingerprint == "" {
		return qrauth.ErrPairingProof
	}
	jid, ok := utils.ParseJID(*job.UnlinkJID)
	if !ok || jid.Device == 0 {
		return errors.New("invalid saved companion device")
	}
	if job.UnlinkCompletedAt == nil {
		assigned, err := w.instanceRepository.IsQRDeviceAssigned(ctx, jid.String())
		if err != nil || assigned {
			return errors.New("companion device assignment not confirmed absent")
		}
	}
	container, err := w.openUnlinkDeviceStore(ctx)
	if err != nil {
		return err
	}
	defer container.Close()
	if job.UnlinkAuthStore != nil {
		identity, err := container.UnlinkStoreIdentity(ctx)
		if err != nil {
			return err
		}
		if identity != *job.UnlinkAuthStore {
			return qrauth.ErrPairingProof
		}
	}
	loadCredential := func() (*store.Device, error) {
		device, err := container.GetUnlinkDevice(ctx, jid)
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
	setProxy := func(proxy ProxyConfig) error {
		address, err := utils.BuildProxyAddress(proxy.Protocol, proxy.Host, proxy.Port, proxy.Username, proxy.Password)
		if err != nil {
			return err
		}
		return client.SetProxyAddress(address)
	}
	if proxy.Required || proxy.Host != "" {
		if err := setProxy(proxy); err != nil && proxy.Required {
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
	if err != nil && ctx.Err() == nil {
		if rotated, ok := w.rotatedUnlinkProxy(proxy); ok {
			if err := setProxy(rotated); err != nil {
				return err
			}
			err = client.ConnectContext(ctx)
		} else if !proxy.Required && strings.Contains(err.Error(), "username/password authentication failed") {
			client.SetProxy(nil)
			err = client.ConnectContext(ctx)
		}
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
	assigned, err := w.instanceRepository.IsQRDeviceAssigned(ctx, jid.String())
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
	beforeDelete func(context.Context, *store.Device) (func(context.Context), error)
	putDevice    func(context.Context, *store.Device) error
	deleteDevice func(context.Context, *store.Device) error
}

type legacyLogoutCleanupKey struct{}

type legacyLogoutConfirmation struct{ received bool }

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
	confirmation, _ := ctx.Value(legacyLogoutCleanupKey{}).(*legacyLogoutConfirmation)
	if confirmation != nil {
		confirmation.received = true
	}
	complete, err := s.beforeDelete(ctx, device)
	if err != nil {
		return err
	}
	deleteDevice := s.deleteDevice
	if deleteDevice == nil {
		deleteDevice = s.DeviceContainer.DeleteDevice
	}
	if complete != nil || confirmation != nil {
		// A recorded or explicit logout is independent of the socket stopping.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if err := deleteDevice(cleanupCtx, device); err != nil {
			return err
		}
		if complete != nil {
			complete(cleanupCtx)
		}
		return nil
	}
	return deleteDevice(ctx, device)
}
