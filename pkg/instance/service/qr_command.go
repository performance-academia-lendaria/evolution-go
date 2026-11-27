package instance_service

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/utils"
)

type QRDeleteBody struct {
	Agent string `json:"agent" binding:"required"`
	Mode  string `json:"mode" binding:"required,oneof=disconnected force cancel absent"`
}

func QRProxyFingerprint(adminKey string, proxy ProxyConfig) string {
	if proxy.Host == "" || proxy.Port == "" || proxy.Username == "" || proxy.Password == "" {
		return ""
	}
	mac := hmac.New(sha256.New, []byte(adminKey))
	protocol := utils.NormalizeProxyProtocol(proxy.Protocol, proxy.Port)
	mac.Write([]byte(strings.Join([]string{proxy.Host, proxy.Port, proxy.Username, proxy.Password, protocol}, "\x00")))
	return hex.EncodeToString(mac.Sum(nil))
}

func (i instances) CreateQR(ctx context.Context, data *CreateStruct, expectedProxy string) error {
	if strings.TrimSpace(i.config.ClientName) == "" {
		return ErrQRHostIdentityRequired
	}
	instance, err := i.newInstance(data)
	if err != nil {
		return err
	}
	body, err := json.Marshal(data)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(body)
	legacyFingerprint := hex.EncodeToString(digest[:])
	if expectedProxy == "" {
		return i.instanceRepository.CreateQR(ctx, instance, legacyFingerprint, data.Proxy == nil)
	}
	if data.Proxy != nil {
		return instance_repository.ErrQRCommandConflict
	}
	matchProxy := func(value string) (matches, required bool) {
		var proxy ProxyConfig
		if json.Unmarshal([]byte(value), &proxy) != nil {
			return false, false
		}
		return hmac.Equal([]byte(expectedProxy), []byte(QRProxyFingerprint(i.config.GlobalApiKey, proxy))), proxy.Required
	}
	var proxy ProxyConfig
	if err := json.Unmarshal([]byte(instance.Proxy), &proxy); err != nil {
		return err
	}
	proxy.Required = true
	stored, err := json.Marshal(proxy)
	if err != nil {
		return err
	}
	instance.Proxy = string(stored)
	digest = sha256.Sum256(append(append(body, 0), []byte(expectedProxy)...))
	hasWorker := i.whatsmeowService.HasQRWorker
	persist := func() error {
		return i.instanceRepository.CreateQR(ctx, instance, hex.EncodeToString(digest[:]), false,
			instance_repository.QRProxyPin{
				LegacyFingerprint: legacyFingerprint,
				Match:             matchProxy,
				HasWorker:         func() bool { return hasWorker(instance.Id) },
			})
	}
	if runtime, ok := i.whatsmeowService.(interface {
		WithQRInstanceLifecycle(context.Context, string, func() error) error
		QRInstanceWorkerReserved(string) bool
	}); ok {
		hasWorker = runtime.QRInstanceWorkerReserved
		return runtime.WithQRInstanceLifecycle(ctx, instance.Id, persist)
	}
	return persist()
}

func (i instances) ReadQRDelete(ctx context.Context, instanceID, operationID string) (instance_model.QRDeleteReceipt, error) {
	if strings.TrimSpace(i.config.ClientName) == "" && operationID != instance_repository.LegacyQRDeleteOperationID(instanceID) {
		return instance_model.QRDeleteReceipt{}, ErrQRHostIdentityRequired
	}
	return i.instanceRepository.ReadQRDeleteReceipt(ctx, instanceID, operationID, i.config.ClientName, "")
}

func (i instances) DeleteQR(ctx context.Context, instanceID, operationID string, data QRDeleteBody) (string, error) {
	if strings.TrimSpace(i.config.ClientName) == "" {
		return "", ErrQRHostIdentityRequired
	}
	digest := sha256.Sum256([]byte(data.Agent))
	command := instance_repository.QRDelete{
		InstanceID: instanceID, OperationID: operationID, ClientName: i.config.ClientName,
		Agent: data.Agent, Fingerprint: hex.EncodeToString(digest[:]),
		Force: data.Mode == "force", Cancel: data.Mode == "cancel", AbsentOnly: data.Mode == "absent",
		LookupUnlinkCredential: i.whatsmeowService.QRUnlinkCredential,
	}
	// A caller timing out can retry the command while this bounded attempt
	// finishes. The receipt is authoritative for the database mutation.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var outcome string
	err := i.whatsmeowService.RemoveQRInstance(ctx, instanceID, command.Force, func(isLive func() bool) (string, *instance_model.Instance, error) {
		var removed *instance_model.Instance
		var err error
		outcome, removed, err = i.instanceRepository.DeleteQR(ctx, command, isLive)
		if err != nil && !errors.Is(err, instance_repository.ErrQRCommandConflict) {
			readCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer stop()
			saved, readErr := i.instanceRepository.ReadQRDelete(readCtx, instanceID, operationID, i.config.ClientName, command.Fingerprint)
			if readErr == nil {
				outcome, err = saved, nil
			}
		}
		return outcome, removed, err
	})
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		readCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		saved, readErr := i.instanceRepository.ReadQRDelete(readCtx, instanceID, operationID, i.config.ClientName, command.Fingerprint)
		if readErr == nil {
			if saved == instance_repository.QRKept {
				return saved, nil
			}
			if runtime, ok := i.whatsmeowService.(interface{ QRRetirementScheduled(string) bool }); ok &&
				runtime.QRRetirementScheduled(instanceID) {
				return saved, nil
			}
			// A terminal receipt can appear after the original callback gave
			// up. Confirm retirement before this attempt reports success.
			retireCtx, release := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer release()
			retireErr := i.whatsmeowService.RemoveQRInstance(retireCtx, instanceID, command.Force,
				func(func() bool) (string, *instance_model.Instance, error) {
					return saved, nil, nil
				})
			if retireErr == nil {
				return saved, nil
			}
		}
	}
	return outcome, err
}

func (i instances) ReadQRCreate(ctx context.Context, id string) (*instance_model.Instance, error) {
	if strings.TrimSpace(i.config.ClientName) == "" {
		return nil, ErrQRHostIdentityRequired
	}
	return i.instanceRepository.ReadQRCreate(ctx, id, i.config.ClientName)
}
