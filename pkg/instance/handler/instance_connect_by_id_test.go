package instance_handler

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_service "github.com/evolution-foundation/evolution-go/pkg/instance/service"
	auth_middleware "github.com/evolution-foundation/evolution-go/pkg/middleware"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type exactConnectService struct {
	instance_service.InstanceService
	instanceID string
}

func (s *exactConnectService) ConnectByID(_ *instance_service.ConnectStruct, id string) (*instance_model.Instance, string, string, error) {
	s.instanceID = id
	return nil, "", "", gorm.ErrRecordNotFound
}

func TestConnectByIDChecksAdminAndNeverFallsBackToToken(t *testing.T) {
	const id = "ab2874ed-0f43-4c9c-bb07-6701bcb66518"
	service := &exactConnectService{}
	cfg := &config.Config{GlobalApiKey: "synthetic-admin"}
	handler := NewInstanceHandler(service, cfg)
	engine := gin.New()
	engine.POST("/instance/connect/:instanceId", auth_middleware.NewMiddleware(cfg, service).AuthAdmin, handler.ConnectByID)

	send := func(id, key, url string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/instance/connect/"+id, strings.NewReader(`{"webhookUrl":"`+url+`"}`))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("apikey", key)
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, request)
		return response
	}

	if response := send(id, "agent-token", "https://example.test/webhook"); response.Code != http.StatusUnauthorized || service.instanceID != "" {
		t.Fatalf("non-admin request reached the exact connect service: HTTP %d", response.Code)
	}
	if response := send("invalid", cfg.GlobalApiKey, "https://example.test/webhook"); response.Code != http.StatusBadRequest || service.instanceID != "" {
		t.Fatalf("invalid ID reached the exact connect service: HTTP %d", response.Code)
	}
	for _, url := range []string{"/relative", "ftp://example.test/path", "https://secret@example.test/webhook", "https://example.test:65536/webhook", "https://example.test:0/webhook"} {
		if response := send(id, cfg.GlobalApiKey, url); response.Code != http.StatusBadRequest || service.instanceID != "" {
			t.Fatalf("invalid webhook URL reached the service: HTTP %d", response.Code)
		}
	}
	if response := send(id, cfg.GlobalApiKey, "https://example.test/webhook"); response.Code != http.StatusNotFound || service.instanceID != id {
		t.Fatalf("missing exact instance must return 404, received HTTP %d for %q", response.Code, service.instanceID)
	}
}
