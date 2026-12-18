package instance_handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_service "github.com/evolution-foundation/evolution-go/pkg/instance/service"
	auth_middleware "github.com/evolution-foundation/evolution-go/pkg/middleware"
	whatsmeow_service "github.com/evolution-foundation/evolution-go/pkg/whatsmeow/service"
	"github.com/gin-gonic/gin"
)

func TestQRProvisioningAdvertisesSavedSessionResume(t *testing.T) {
	r := gin.New()
	r.GET("/qr-provisioning", NewInstanceHandler(nil, &config.Config{}).QRProvisioning)
	reply := httptest.NewRecorder()
	r.ServeHTTP(reply, httptest.NewRequest(http.MethodGet, "/qr-provisioning", nil))
	var payload struct {
		Data struct {
			ResumeSession bool `json:"resumeSession"`
		} `json:"data"`
	}
	if err := json.Unmarshal(reply.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if reply.Code != http.StatusOK || !payload.Data.ResumeSession {
		t.Fatal("producer does not advertise saved-session resumption")
	}
}

type resumeSessionService struct {
	instance_service.InstanceService
	id, callback, jid string
	err               error
}

func (s *resumeSessionService) ResumeQRSession(_ context.Context, id, callback, jid, _ string) error {
	s.id, s.callback, s.jid = id, callback, jid
	return s.err
}

func TestResumeQRSessionRequiresAdminAndExactTarget(t *testing.T) {
	const id = "ab2874ed-0f43-4c9c-bb07-6701bcb66518"
	const callback = "https://example.test/whatsapp/webhook"
	const jid = "15550001838:2@s.whatsapp.net"
	const payload = `{"webhookUrl":"` + callback + `","jid":"` + jid + `"}`
	cfg := &config.Config{GlobalApiKey: "synthetic-admin"}
	svc := &resumeSessionService{}
	r := gin.New()
	r.POST("/resume/:instanceId", auth_middleware.NewMiddleware(cfg, svc).AuthAdmin,
		NewInstanceHandler(svc, cfg).ResumeQRSession)
	var lastBody string
	send := func(target, token, body string) int {
		req := httptest.NewRequest(http.MethodPost, "/resume/"+target, strings.NewReader(body))
		req.Header.Set("apikey", token)
		req.Header.Set("content-type", "application/json")
		result := httptest.NewRecorder()
		r.ServeHTTP(result, req)
		lastBody = result.Body.String()
		return result.Code
	}
	if result := send(id, "ordinary-instance-token", payload); result != http.StatusUnauthorized || svc.id != "" {
		t.Fatalf("non-admin dispatch reached the service: %d", result)
	}
	if result := send("unknown", cfg.GlobalApiKey, payload); result != http.StatusBadRequest || svc.id != "" {
		t.Fatalf("non-UUID dispatch reached the service: %d", result)
	}
	if result := send(id, cfg.GlobalApiKey, `{"webhookUrl":"`+callback+`"}`); result != http.StatusBadRequest || svc.id != "" {
		t.Fatalf("missing identity reached the service: %d", result)
	}
	if result := send(id, cfg.GlobalApiKey, payload); result != http.StatusAccepted ||
		svc.id != id || svc.callback != callback || svc.jid != jid {
		t.Fatalf("unexpected resumption result: %d", result)
	}
	for _, failure := range []error{whatsmeow_service.ErrQRPairingPending, whatsmeow_service.ErrWAVersionNotReady} {
		svc.err = failure
		if result := send(id, cfg.GlobalApiKey, payload); result != http.StatusServiceUnavailable ||
			!strings.Contains(lastBody, "EVOLUTION_GO_RESUME_NOT_ADMITTED") {
			t.Fatalf("%v before admission should return a retryable outcome: %d %s", failure, result, lastBody)
		}
	}
	svc.err = whatsmeow_service.ErrQRSessionUnavailable
	if result := send(id, cfg.GlobalApiKey, payload); result != http.StatusConflict {
		t.Fatalf("unavailable credential must be reported as a conflict: %d", result)
	}
}
