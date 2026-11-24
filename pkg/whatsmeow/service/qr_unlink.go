package whatsmeow_service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/evolution-foundation/evolution-go/pkg/utils"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func (w *whatsmeowService) openDeviceStore(ctx context.Context) (*sqlstore.Container, error) {
	return w.deviceStore.get(func() (*sqlstore.Container, error) {
		var logger waLog.Logger
		if w.config.WaDebug != "" {
			logger = waLog.Stdout("Database", w.config.WaDebug, true)
		}
		if w.config.PostgresAuthDB != "" {
			return sqlstore.New(ctx, "postgres", w.config.PostgresAuthDB, logger)
		}
		dsn := fmt.Sprintf("file:%s/dbdata/main.db?_pragma=foreign_keys(1)&_busy_timeout=5000&cache=shared&mode=rwc&_journal_mode=WAL", w.exPath)
		return sqlstore.New(ctx, "sqlite", dsn, logger)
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
	w.completeQRUnlink(job.InstanceID)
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

func (w *whatsmeowService) unlinkStoredDevice(ctx context.Context, job *instance_model.QRCommand) error {
	jid, ok := utils.ParseJID(*job.UnlinkJID)
	if !ok || jid.Device == 0 {
		return errors.New("invalid saved companion device")
	}
	assigned, err := w.instanceRepository.IsQRDeviceAssigned(ctx, jid.String())
	if err != nil || assigned {
		return errors.New("companion device assignment not confirmed absent")
	}
	container, err := w.openDeviceStore(ctx)
	if err != nil {
		return err
	}
	device, err := container.GetDevice(ctx, jid)
	if err != nil {
		return err
	}
	if device == nil {
		// Logout removes the device from the auth store before the result is
		// written back. A successful lookup with no credentials is terminal.
		return nil
	}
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
		if err != nil {
			return err
		}
		if err := client.SetProxyAddress(address); err != nil {
			return err
		}
	}

	authenticated := make(chan struct{}, 1)
	revoked := make(chan struct{}, 1)
	client.AddEventHandler(func(event any) {
		var result chan struct{}
		switch event.(type) {
		case *events.Connected:
			result = authenticated
		case *events.LoggedOut:
			result = revoked
		default:
			return
		}
		select {
		case result <- struct{}{}:
		default:
		}
	})
	defer client.Disconnect()
	if err := client.ConnectContext(ctx); err != nil {
		return err
	}
	select {
	case <-revoked:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-authenticated:
	}
	assigned, err = w.instanceRepository.IsQRDeviceAssigned(ctx, jid.String())
	if err != nil || assigned {
		return errors.New("companion device assignment changed")
	}
	return client.Logout(ctx)
}
