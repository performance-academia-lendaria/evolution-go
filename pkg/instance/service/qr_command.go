package instance_service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
)

type QRDeleteBody struct {
	Agent string `json:"agent" binding:"required"`
	Mode  string `json:"mode" binding:"required,oneof=disconnected force cancel"`
}

func (i instances) CreateQR(ctx context.Context, data *CreateStruct) error {
	if strings.TrimSpace(i.config.ClientName) == "" {
		return ErrQRHostIdentityRequired
	}
	instance, err := i.newInstance(data)
	if err != nil {
		return err
	}
	// Bind the receipt to the stable wire request. A host proxy fallback
	// is applied when the worker starts and is independent of the request.
	body, err := json.Marshal(data)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(body)
	return i.instanceRepository.CreateQR(ctx, instance, hex.EncodeToString(digest[:]), data.Proxy == nil)
}

func (i instances) ReadQRDelete(ctx context.Context, instanceID, operationID string) (string, error) {
	if strings.TrimSpace(i.config.ClientName) == "" {
		return "", ErrQRHostIdentityRequired
	}
	return i.instanceRepository.ReadQRDelete(ctx, instanceID, operationID, i.config.ClientName)
}

func (i instances) DeleteQR(ctx context.Context, instanceID, operationID string, data QRDeleteBody) (string, error) {
	if strings.TrimSpace(i.config.ClientName) == "" {
		return "", ErrQRHostIdentityRequired
	}
	digest := sha256.Sum256([]byte(data.Agent))
	command := instance_repository.QRDelete{
		InstanceID: instanceID, OperationID: operationID, ClientName: i.config.ClientName,
		Agent: data.Agent, Fingerprint: hex.EncodeToString(digest[:]),
		Force: data.Mode == "force", Cancel: data.Mode == "cancel",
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
			saved, readErr := i.ReadQRDelete(readCtx, instanceID, operationID)
			if readErr == nil {
				outcome, err = saved, nil
			}
		}
		return outcome, removed, err
	})
	return outcome, err
}
