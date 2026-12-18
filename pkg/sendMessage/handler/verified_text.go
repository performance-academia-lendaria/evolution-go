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

// SendVerifiedText is registered behind Auth, which validates the expected
// instance header and resolves the actual instance from the token.
func (s *sendHandler) SendVerifiedText(ctx *gin.Context) {
	if len(ctx.Request.Header.Values(auth_middleware.ExpectedInstanceIDHeader)) == 0 {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "expected instance id is required"})
		return
	}

	var data send_service.VerifiedTextStruct
	body, err := io.ReadAll(ctx.Request.Body)
	if err != nil || json.Unmarshal(body, &data) != nil {
		ctx.JSON(http.StatusBadRequest, gin.H{"error": "invalid verified text request"})
		return
	}

	value, _ := ctx.Get("instance")
	instance, ok := value.(*instance_model.Instance)
	if !ok || instance == nil {
		ctx.JSON(http.StatusUnauthorized, gin.H{"error": "not authorized"})
		return
	}
	message, err := s.sendMessageService.SendVerifiedText(ctx.Request.Context(), &data, instance)
	switch {
	case err == nil:
		ctx.JSON(http.StatusOK, gin.H{"message": "success", "data": message})
	case errors.Is(err, send_service.ErrInvalidVerifiedText):
		ctx.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	case errors.Is(err, send_service.ErrVerifiedTextMismatch):
		ctx.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	case errors.Is(err, send_service.ErrVerifiedTextUnproven):
		ctx.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
	default:
		// A send may have reached the provider. Preserve a generic send error
		// distinct from a pre-dispatch refusal, and never invoke SendText.
		ctx.JSON(http.StatusInternalServerError, gin.H{"error": "verified text send failed"})
	}
}
