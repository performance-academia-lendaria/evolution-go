package instance_handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	instance_service "github.com/evolution-foundation/evolution-go/pkg/instance/service"
	auth_middleware "github.com/evolution-foundation/evolution-go/pkg/middleware"
	"github.com/gin-gonic/gin"
)

type qrCommandService struct {
	instance_service.InstanceService
	created string
	deleted instance_service.QRDeleteBody
}

func (s *qrCommandService) CreateQR(_ context.Context, data *instance_service.CreateStruct, _ string) error {
	s.created = data.InstanceId
	return instance_repository.ErrQRInstanceRetired
}

func (s *qrCommandService) DeleteQR(_ context.Context, _, _ string, body instance_service.QRDeleteBody) (string, error) {
	s.deleted = body
	return instance_repository.QRKept, nil
}

func TestQRCommandHTTPUsesAdminAndExactIDs(t *testing.T) {
	const instanceID = "ab2874ed-0f43-4c9c-bb07-6701bcb66518"
	const operationID = "9fb06aae-920d-4d64-8873-a1002dc30536"
	cfg := &config.Config{GlobalApiKey: "synthetic-admin"}
	service := &qrCommandService{}
	handler := NewInstanceHandler(service, cfg)
	engine := gin.New()
	admin := auth_middleware.NewMiddleware(cfg, service).AuthAdmin
	engine.POST("/instance/qr-create/:instanceId", admin, handler.CreateQR)
	engine.POST("/instance/qr-delete/:instanceId/:operationId", admin, handler.DeleteQR)

	request := func(path, key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("apikey", key)
		req.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		engine.ServeHTTP(recorder, req)
		return recorder
	}
	createPath := "/instance/qr-create/" + instanceID
	if response := request(createPath, "instance-token", `{"name":"agent","token":"agent"}`); response.Code != http.StatusUnauthorized || service.created != "" {
		t.Fatal("instance authorization reached admin creation")
	}
	if response := request(createPath, cfg.GlobalApiKey, `{"name":"agent","token":"agent","instanceId":"wrong"}`); response.Code != http.StatusBadRequest || service.created != "" {
		t.Fatal("a conflicting ID reached the command")
	}
	if response := request(createPath, cfg.GlobalApiKey, `{"name":"agent","token":"agent"}`); response.Code != http.StatusGone || service.created != instanceID {
		t.Fatalf("retired UUID was not reported: %d %s", response.Code, response.Body)
	}
	deletePath := "/instance/qr-delete/" + instanceID + "/" + operationID
	if response := request(deletePath, cfg.GlobalApiKey, `{"agent":"agent","mode":"cancel"}`); response.Code != http.StatusOK || service.deleted.Mode != "cancel" || !strings.Contains(response.Body.String(), `"kept"`) {
		t.Fatalf("cancellation receipt was not returned: %d %s", response.Code, response.Body)
	}
}
