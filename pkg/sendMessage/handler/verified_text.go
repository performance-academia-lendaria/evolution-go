package send_handler

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	auth_middleware "github.com/evolution-foundation/evolution-go/pkg/middleware"
	send_service "github.com/evolution-foundation/evolution-go/pkg/sendMessage/service"
	"github.com/gin-gonic/gin"
)

const maxVerifiedTextBodyBytes = 64 << 10

// The Auth middleware resolves the instance and validates the pin's value.
func verifiedTextInstance(ctx *gin.Context) *instance_model.Instance {
	if len(ctx.Request.Header.Values(auth_middleware.ExpectedInstanceIDHeader)) == 0 {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "expected instance id is required"})
		return nil
	}
	value, _ := ctx.Get("instance")
	instance, ok := value.(*instance_model.Instance)
	if !ok || instance == nil {
		ctx.JSON(http.StatusUnauthorized, gin.H{"error": "not authorized"})
		return nil
	}
	return instance
}

func (s *sendHandler) CheckVerifiedText(ctx *gin.Context) {
	ctx.Header("Cache-Control", "no-store")
	if verifiedTextInstance(ctx) != nil {
		ctx.Status(http.StatusNoContent)
	}
}

func (s *sendHandler) SendVerifiedText(ctx *gin.Context) {
	instance := verifiedTextInstance(ctx)
	if instance == nil {
		return
	}
	var data send_service.VerifiedTextStruct
	body, err := io.ReadAll(http.MaxBytesReader(ctx.Writer, ctx.Request.Body, maxVerifiedTextBodyBytes))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		ctx.JSON(http.StatusRequestEntityTooLarge, gin.H{"error": "verified text request is too large"})
		return
	}
	if err != nil || json.Unmarshal(body, &data) != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "invalid verified text request"})
		return
	}

	message, err := s.sendMessageService.SendVerifiedText(ctx.Request.Context(), &data, instance)
	switch {
	case err == nil:
		ctx.JSON(http.StatusOK, gin.H{"message": "success", "data": message})
	case errors.Is(err, send_service.ErrInvalidVerifiedText):
		ctx.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	case errors.Is(err, send_service.ErrVerifiedTextMismatch):
		ctx.JSON(http.StatusConflict, gin.H{
			"code":  "EVOLUTION_GO_RECIPIENT_MISMATCH",
			"error": err.Error(),
		})
	case errors.Is(err, send_service.ErrVerifiedTextUnproven):
		ctx.JSON(http.StatusServiceUnavailable, gin.H{
			"code":  "EVOLUTION_GO_RECIPIENT_UNAVAILABLE",
			"error": err.Error(),
		})
	default:
		// A send may have reached the provider. Preserve a generic send error
		// distinct from a pre-dispatch refusal, and never invoke SendText.
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "verified text send failed"})
	}
}
