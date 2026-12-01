package auth_middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_service "github.com/evolution-foundation/evolution-go/pkg/instance/service"
	"github.com/gin-gonic/gin"
)

type instanceTokenLookup struct {
	instance_service.InstanceService
	instance *instance_model.Instance
}

func (i instanceTokenLookup) GetInstanceByToken(string) (*instance_model.Instance, error) {
	return i.instance, nil
}

func TestAuthRejectsExpectedInstanceAfterTokenMoves(t *testing.T) {
	currentID := "1b6ab6f3-d3f2-45f9-a968-432711459a0b"
	m := NewMiddleware(nil, instanceTokenLookup{
		instance: &instance_model.Instance{Id: currentID},
	})
	router := gin.New()
	router.POST("/send/text", m.Auth, func(ctx *gin.Context) {
		ctx.Status(http.StatusNoContent)
	})

	for name, c := range map[string]struct {
		expected string
		status   int
	}{
		"token moved":        {"58053d2c-c977-49b2-8d3f-9df5706ac667", http.StatusConflict},
		"unchanged instance": {currentID, http.StatusNoContent},
		"legacy caller":      {"", http.StatusNoContent},
	} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/send/text", nil)
			req.Header.Set("apikey", "synthetic-instance-token")
			if c.expected != "" {
				req.Header.Set("X-Evolution-Instance-ID", c.expected)
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if rec.Code != c.status {
				t.Fatalf("HTTP %d, want %d", rec.Code, c.status)
			}
		})
	}
}
