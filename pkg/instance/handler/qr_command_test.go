package instance_handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	instance_service "github.com/evolution-foundation/evolution-go/pkg/instance/service"
	auth_middleware "github.com/evolution-foundation/evolution-go/pkg/middleware"
	"github.com/gin-gonic/gin"
)

type qrCommandService struct {
	instance_service.InstanceService
	created                string
	deleted                instance_service.QRDeleteBody
	unlinkPending          bool
	reconciliationRequired bool
	resetInstance          string
}

func (s *qrCommandService) CreateQR(_ context.Context, data *instance_service.CreateStruct, _ string) error {
	s.created = data.InstanceId
	return instance_repository.ErrQRInstanceRetired
}

func (s *qrCommandService) DeleteQR(_ context.Context, _, _ string, body instance_service.QRDeleteBody) (string, error) {
	s.deleted = body
	if body.Mode == "force" {
		return instance_repository.QRDeleted, nil
	}
	return instance_repository.QRKept, nil
}

func (s *qrCommandService) ReadQRDelete(context.Context, string, string) (instance_model.QRDeleteReceipt, error) {
	return instance_model.QRDeleteReceipt{Outcome: instance_repository.QRDeleted, UnlinkPending: s.unlinkPending,
		UnlinkReconciliationRequired: s.reconciliationRequired}, nil
}

func (s *qrCommandService) Delete(_ context.Context, id string) (instance_model.QRDeleteReceipt, error) {
	return instance_model.QRDeleteReceipt{Outcome: instance_repository.QRDeleted, UnlinkPending: s.unlinkPending,
		UnlinkReconciliationRequired: s.reconciliationRequired, OperationID: instance_repository.LegacyQRDeleteOperationID(id)}, nil
}

func (s *qrCommandService) ResetRejectedPairing(_ context.Context, id string) error {
	s.resetInstance = id
	return nil
}

func (s *qrCommandService) Logout(instance *instance_model.Instance) (*instance_model.Instance, error) {
	return instance, nil
}

func TestLogoutRequiresExplicitOptInToResetRejectedPairing(t *testing.T) {
	const id = "ab2874ed-0f43-4c9c-bb07-6701bcb66518"
	service := &qrCommandService{}
	engine := gin.New()
	engine.Use(func(ctx *gin.Context) { ctx.Set("instance", &instance_model.Instance{Id: id}) })
	engine.DELETE("/instance/logout", NewInstanceHandler(service, &config.Config{}).Logout)
	for _, suffix := range []string{"", "?resetRejectedPairing=false", "?resetRejectedPairing=true"} {
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, httptest.NewRequest(http.MethodDelete, "/instance/logout"+suffix, nil))
		expectedReset := ""
		if suffix == "?resetRejectedPairing=true" {
			expectedReset = id
		}
		if response.Code != http.StatusOK || service.resetInstance != expectedReset {
			t.Fatalf("logout changed its action for %q: %d", suffix, response.Code)
		}
	}
}

func TestLegacyDeleteReturnsThePendingUnlinkReceipt(t *testing.T) {
	const id = "ab2874ed-0f43-4c9c-bb07-6701bcb66518"
	service := &qrCommandService{unlinkPending: true, reconciliationRequired: true}
	engine := gin.New()
	handler := NewInstanceHandler(service, &config.Config{})
	engine.DELETE("/instance/delete/:instanceId", handler.Delete)
	engine.GET("/instance/qr-delete/:instanceId/:operationId", handler.ReadQRDelete)
	engine.POST("/instance/qr-delete/:instanceId/:operationId", handler.DeleteQR)
	call := func(suffix string) *httptest.ResponseRecorder {
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, httptest.NewRequest(http.MethodDelete, "/instance/delete/"+id+suffix, nil))
		return response
	}
	location := "/instance/qr-delete/" + id + "/" + instance_repository.LegacyQRDeleteOperationID(id)
	legacy := call("")
	if legacy.Code != http.StatusAccepted || legacy.Header().Get("Location") != location {
		t.Fatalf("older Managers must receive the origin-relative receipt: %d %s", legacy.Code, legacy.Header().Get("Location"))
	}
	response := call("?receiptLocation=relative")
	publicRequest := httptest.NewRequest(http.MethodDelete, "https://example.test/proxy/instance/delete/"+id, nil)
	publicReceipt, err := publicRequest.URL.Parse(response.Header().Get("Location"))
	if err != nil || response.Code != http.StatusAccepted || publicReceipt.Path != "/proxy"+location ||
		!strings.Contains(response.Body.String(), `"unlinkPending":true`) ||
		!strings.Contains(response.Body.String(), `"unlinkReconciliationRequired":true`) {
		t.Fatalf("legacy deletion hid its pending unlink: %d %s", response.Code, response.Body)
	}
	poll := httptest.NewRecorder()
	engine.ServeHTTP(poll, httptest.NewRequest(http.MethodGet, strings.TrimPrefix(publicReceipt.Path, "/proxy"), nil))
	if poll.Code != http.StatusAccepted || !strings.Contains(poll.Body.String(), `"unlinkPending":true`) ||
		!strings.Contains(poll.Body.String(), `"unlinkReconciliationRequired":true`) {
		t.Fatalf("the advertised receipt could not be read: %d %s", poll.Code, poll.Body)
	}
	reserved := httptest.NewRecorder()
	engine.ServeHTTP(reserved, httptest.NewRequest(http.MethodPost, location, strings.NewReader(`{"agent":"fixture","mode":"force"}`)))
	if reserved.Code != http.StatusBadRequest || service.deleted.Mode != "" {
		t.Fatalf("the reserved operation accepted a new command: %d %s", reserved.Code, reserved.Body)
	}
	service.unlinkPending = false
	service.reconciliationRequired = false
	if response := call(""); response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"message":"success"`) ||
		!strings.Contains(response.Body.String(), `"operationId":"`+instance_repository.LegacyQRDeleteOperationID(id)+`"`) {
		t.Fatalf("completed deletion lost its legacy response: %d %s", response.Code, response.Body)
	}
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
	engine.GET("/instance/qr-delete/:instanceId/:operationId", admin, handler.ReadQRDelete)

	request := func(path, key, body string) *httptest.ResponseRecorder {
		method := http.MethodPost
		if body == "" {
			method = http.MethodGet
		}
		req := httptest.NewRequest(method, path, strings.NewReader(body))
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
	service.unlinkPending = true
	if response := request(deletePath, cfg.GlobalApiKey, `{"agent":"agent","mode":"force"}`); response.Code != http.StatusAccepted || !strings.Contains(response.Body.String(), `"unlinkPending":true`) || !strings.Contains(response.Body.String(), `"outcome":"unlink-pending"`) {
		t.Fatalf("local delete returned a completed response: %d %s", response.Code, response.Body)
	}
	if response := request(deletePath, cfg.GlobalApiKey, ""); response.Code != http.StatusAccepted {
		t.Fatalf("pending unlink receipt not returned: %d %s", response.Code, response.Body)
	}
	service.unlinkPending = false
	if response := request(deletePath, cfg.GlobalApiKey, ""); response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"unlinkPending":false`) {
		t.Fatalf("completed unlink not returned: %d %s", response.Code, response.Body)
	}
}
