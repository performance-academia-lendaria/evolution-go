package instance_handler

import (
	"encoding/json"
	"errors"
	"net/http"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	instance_service "github.com/evolution-foundation/evolution-go/pkg/instance/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

const QRProxyHeader = "X-Evolution-QR-Proxy"

// @Summary Create a QR connection with a durable result
// @Tags Instance
// @Accept json
// @Produce json
// @Param apikey header string true "Host administration key"
// @Param instanceId path string true "Reserved instance UUID"
// @Param X-Evolution-QR-Proxy header string false "Required host proxy fingerprint"
// @Param instance body instance_service.CreateStruct true "Instance settings"
// @Success 200 {object} gin.H
// @Failure 400 {object} gin.H
// @Failure 409 {object} gin.H
// @Failure 410 {object} gin.H
// @Failure 503 {object} gin.H
// @Router /instance/qr-create/{instanceId} [post]
func (i *instanceHandler) CreateQR(ctx *gin.Context) {
	id, err := uuid.Parse(ctx.Param("instanceId"))
	if err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "invalid instance ID"})
		return
	}
	var data instance_service.CreateStruct
	if err := ctx.ShouldBindJSON(&data); err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "invalid create request"})
		return
	}
	if data.InstanceId != "" && data.InstanceId != id.String() {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "instance ID must match the reservation"})
		return
	}
	data.InstanceId = id.String()
	if err := validateCreate(&data); err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	expected := ctx.GetHeader(QRProxyHeader)
	if expected != "" && data.Proxy != nil {
		respondQRCommand(ctx, "", instance_repository.ErrQRCommandConflict)
		return
	}
	respondQRCommand(ctx, instance_repository.QRCreated, i.instanceService.CreateQR(ctx.Request.Context(), &data, expected))
}

// @Summary Read a durable QR creation outcome
// @Tags Instance
// @Produce json
// @Param apikey header string true "Host administration key"
// @Param instanceId path string true "Exact instance UUID"
// @Success 200 {object} gin.H
// @Failure 404 {object} gin.H
// @Failure 410 {object} gin.H
// @Router /instance/qr-create/{instanceId} [get]
func (i *instanceHandler) ReadQRCreate(ctx *gin.Context) {
	id, err := uuid.Parse(ctx.Param("instanceId"))
	if err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "invalid instance ID"})
		return
	}
	instance, err := i.instanceService.ReadQRCreate(ctx.Request.Context(), id.String())
	if err != nil {
		respondQRCommand(ctx, "", err)
		return
	}
	reply := gin.H{"outcome": instance_repository.QRCreated}
	var proxy instance_service.ProxyConfig
	if json.Unmarshal([]byte(instance.Proxy), &proxy) == nil {
		if hash := i.proxyFingerprint(proxy.Host, proxy.Port, proxy.Username, proxy.Password, proxy.Protocol); hash != "" {
			reply["proxyFingerprint"] = hash
			if proxy.Required {
				reply["proxyRequired"] = true
			}
		}
	}
	ctx.JSON(http.StatusOK, gin.H{"data": reply})
}

// @Summary Execute or cancel an exact QR deletion command
// @Tags Instance
// @Accept json
// @Produce json
// @Param apikey header string true "Host administration key"
// @Param instanceId path string true "Exact instance UUID"
// @Param operationId path string true "Deletion command UUID"
// @Param command body instance_service.QRDeleteBody true "Agent and deletion mode"
// @Success 200 {object} gin.H
// @Failure 400 {object} gin.H
// @Failure 409 {object} gin.H
// @Failure 503 {object} gin.H
// @Router /instance/qr-delete/{instanceId}/{operationId} [post]
func (i *instanceHandler) DeleteQR(ctx *gin.Context) {
	instanceID, operationID, ok := qrDeletePath(ctx)
	if !ok {
		return
	}
	var data instance_service.QRDeleteBody
	if err := ctx.ShouldBindJSON(&data); err != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "invalid delete command"})
		return
	}
	outcome, err := i.instanceService.DeleteQR(ctx.Request.Context(), instanceID, operationID, data)
	if err != nil || (outcome != instance_repository.QRDeleted && outcome != instance_repository.QRAbsent) {
		respondQRDelete(ctx, instance_model.QRDeleteReceipt{Outcome: outcome}, err)
		return
	}
	receipt, err := i.instanceService.ReadQRDelete(ctx.Request.Context(), instanceID, operationID)
	respondQRDelete(ctx, receipt, err)
}

// @Summary Read a durable QR deletion outcome
// @Tags Instance
// @Produce json
// @Param apikey header string true "Host administration key"
// @Param instanceId path string true "Exact instance UUID"
// @Param operationId path string true "Deletion command UUID"
// @Success 200 {object} gin.H
// @Failure 404 {object} gin.H
// @Router /instance/qr-delete/{instanceId}/{operationId} [get]
func (i *instanceHandler) ReadQRDelete(ctx *gin.Context) {
	instanceID, operationID, ok := qrDeletePath(ctx)
	if !ok {
		return
	}
	receipt, err := i.instanceService.ReadQRDelete(ctx.Request.Context(), instanceID, operationID)
	respondQRDelete(ctx, receipt, err)
}

func respondQRDelete(ctx *gin.Context, receipt instance_model.QRDeleteReceipt, err error) {
	if err != nil {
		respondQRCommand(ctx, "", err)
		return
	}
	status := http.StatusOK
	if receipt.UnlinkPending {
		status = http.StatusAccepted
		// Older consumers accept "deleted" and "absent" as terminal.
		receipt.Outcome = "unlink-pending"
	}
	ctx.JSON(status, gin.H{"data": receipt})
}

func qrDeletePath(ctx *gin.Context) (string, string, bool) {
	instanceID, instanceErr := uuid.Parse(ctx.Param("instanceId"))
	operationID, operationErr := uuid.Parse(ctx.Param("operationId"))
	if instanceErr != nil || operationErr != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "invalid instance or operation ID"})
		return "", "", false
	}
	if operationID.String() == instance_repository.LegacyQRDeleteOperationID(instanceID.String()) {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "reserved operation ID"})
		return "", "", false
	}
	return instanceID.String(), operationID.String(), true
}

func respondQRCommand(ctx *gin.Context, outcome string, err error) {
	switch {
	case err == nil:
		ctx.JSON(http.StatusOK, gin.H{"data": gin.H{"outcome": outcome}})
	case errors.Is(err, gorm.ErrRecordNotFound):
		ctx.JSON(http.StatusNotFound, gin.H{"error": "QR command not found"})
	case errors.Is(err, instance_repository.ErrQRCommandConflict):
		ctx.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	case errors.Is(err, instance_repository.ErrQRInstanceRetired):
		ctx.JSON(http.StatusGone, gin.H{"error": err.Error()})
	case errors.Is(err, instance_service.ErrQRHostIdentityRequired):
		ctx.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
	default:
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "QR command could not be confirmed"})
	}
}
