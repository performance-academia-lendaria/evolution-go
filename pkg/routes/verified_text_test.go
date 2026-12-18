package routes

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	call_handler "github.com/evolution-foundation/evolution-go/pkg/call/handler"
	chat_handler "github.com/evolution-foundation/evolution-go/pkg/chat/handler"
	community_handler "github.com/evolution-foundation/evolution-go/pkg/community/handler"
	"github.com/evolution-foundation/evolution-go/pkg/config"
	group_handler "github.com/evolution-foundation/evolution-go/pkg/group/handler"
	instance_handler "github.com/evolution-foundation/evolution-go/pkg/instance/handler"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_service "github.com/evolution-foundation/evolution-go/pkg/instance/service"
	label_handler "github.com/evolution-foundation/evolution-go/pkg/label/handler"
	message_handler "github.com/evolution-foundation/evolution-go/pkg/message/handler"
	auth_middleware "github.com/evolution-foundation/evolution-go/pkg/middleware"
	newsletter_handler "github.com/evolution-foundation/evolution-go/pkg/newsletter/handler"
	poll_handler "github.com/evolution-foundation/evolution-go/pkg/poll/handler"
	send_handler "github.com/evolution-foundation/evolution-go/pkg/sendMessage/handler"
	send_service "github.com/evolution-foundation/evolution-go/pkg/sendMessage/service"
	server_handler "github.com/evolution-foundation/evolution-go/pkg/server/handler"
	user_handler "github.com/evolution-foundation/evolution-go/pkg/user/handler"
	"github.com/gin-gonic/gin"
)

const (
	verifiedPath    = "/send/text/verified"
	fixtureID       = "1b6ab6f3-d3f2-45f9-a968-432711459a0b"
	fixtureToken    = "fixture-instance-token"
	fixtureAdminKey = "fixture-admin-token"
	validTextBody   = `{"number":"5511987654321","expectedLid":"123456789@lid","text":"fixture","formatJid":true}`
)

type verifiedRouteTokenLookup struct {
	instance_service.InstanceService
}

func (verifiedRouteTokenLookup) GetInstanceByToken(token string) (*instance_model.Instance, error) {
	if token == fixtureToken {
		return &instance_model.Instance{Id: fixtureID, Token: token}, nil
	}
	return nil, errors.New("unknown token")
}

type verifiedRouteSendSpy struct {
	send_service.SendService
	verified func(*send_service.VerifiedTextStruct, *instance_model.Instance) (*send_service.MessageSendStruct, error)
	legacy   func(*send_service.TextStruct, *instance_model.Instance) (*send_service.MessageSendStruct, error)
}

func (s verifiedRouteSendSpy) SendVerifiedText(_ context.Context, data *send_service.VerifiedTextStruct, instance *instance_model.Instance) (*send_service.MessageSendStruct, error) {
	return s.verified(data, instance)
}

func (s verifiedRouteSendSpy) SendText(data *send_service.TextStruct, instance *instance_model.Instance) (*send_service.MessageSendStruct, error) {
	return s.legacy(data, instance)
}

func verifiedFixtureRouter(service send_service.SendService) *gin.Engine {
	cfg := &config.Config{GlobalApiKey: fixtureAdminKey}
	r := NewRouter(auth_middleware.NewMiddleware(cfg, verifiedRouteTokenLookup{}),
		instance_handler.NewInstanceHandler(nil, cfg), user_handler.NewUserHandler(nil), send_handler.NewSendHandler(service),
		message_handler.NewMessageHandler(nil), chat_handler.NewChatHandler(nil), group_handler.NewGroupHandler(nil),
		call_handler.NewCallHandler(nil), community_handler.NewCommunityHandler(nil), label_handler.NewLabelHandler(nil),
		newsletter_handler.NewNewsletterHandler(nil), poll_handler.NewPollHandler(nil, nil), server_handler.NewServerHandler())
	router := gin.New()
	r.AssignRoutes(router)
	return router
}

func verifiedFixtureRequest(router *gin.Engine, method, path, token string, expected []string, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("apikey", token)
	for _, value := range expected {
		req.Header.Add(auth_middleware.ExpectedInstanceIDHeader, value)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec
}

func TestVerifiedTextRouteRequiresInstancePin(t *testing.T) {
	// The zero service fails if any refused request reaches a send method.
	router := verifiedFixtureRouter(verifiedRouteSendSpy{})
	for _, tc := range []struct {
		name     string
		method   string
		path     string
		token    string
		expected []string
		want     int
	}{
		{"no credential", http.MethodPost, verifiedPath, "", []string{fixtureID}, http.StatusUnauthorized},
		{"admin token alone", http.MethodPost, verifiedPath, fixtureAdminKey, []string{fixtureID}, http.StatusUnauthorized},
		{"wrong instance token", http.MethodPost, verifiedPath, "unknown", []string{fixtureID}, http.StatusUnauthorized},
		{"absent instance header", http.MethodPost, verifiedPath, fixtureToken, nil, http.StatusBadRequest},
		{"empty instance header", http.MethodPost, verifiedPath, fixtureToken, []string{""}, http.StatusBadRequest},
		{"invalid instance UUID", http.MethodPost, verifiedPath, fixtureToken, []string{"bad-uuid"}, http.StatusBadRequest},
		{"repeated instance UUID", http.MethodPost, verifiedPath, fixtureToken, []string{fixtureID, fixtureID}, http.StatusBadRequest},
		{"wrong resolved instance", http.MethodPost, verifiedPath, fixtureToken, []string{"58053d2c-c977-49b2-8d3f-9df5706ac667"}, http.StatusConflict},
		{"capability available", http.MethodGet, verifiedPath, fixtureToken, []string{fixtureID}, http.StatusNoContent},
		{"capability requires token", http.MethodGet, verifiedPath, "", []string{fixtureID}, http.StatusUnauthorized},
		{"capability requires pin", http.MethodGet, verifiedPath, fixtureToken, nil, http.StatusBadRequest},
		{"capability forbids wrong instance", http.MethodGet, verifiedPath, fixtureToken, []string{"58053d2c-c977-49b2-8d3f-9df5706ac667"}, http.StatusConflict},
		{"invalid subroute", http.MethodPost, verifiedPath + "/extra", fixtureToken, []string{fixtureID}, http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := verifiedFixtureRequest(router, tc.method, tc.path, tc.token, tc.expected, validTextBody)
			if rec.Code != tc.want {
				t.Fatalf("status %d, want %d, body %s", rec.Code, tc.want, rec.Body)
			}
		})
	}
}

func TestVerifiedTextRouteRejectsMalformedInputBeforeSessionLookup(t *testing.T) {
	router := verifiedFixtureRouter(send_service.NewSendService(nil, nil, nil, nil))
	for name, body := range map[string]string{
		"empty body":          "",
		"null body":           "null",
		"trailing JSON":       validTextBody + " {}",
		"missing expectedLid": `{"number":"12025550100","text":"fixture"}`,
		"empty text":          strings.Replace(validTextBody, `"text":"fixture"`, `"text":""`, 1),
		"numeric number":      strings.Replace(validTextBody, `"5511987654321"`, "5511987654321", 1),
		"formatted number":    strings.Replace(validTextBody, "5511987654321", "+55 11987654321", 1),
		"phone JID":           strings.Replace(validTextBody, "5511987654321", "5511987654321@s.whatsapp.net", 1),
		"hosted LID":          strings.Replace(validTextBody, "@lid", "@hosted.lid", 1),
		"device LID":          strings.Replace(validTextBody, "@lid", ":1@lid", 1),
		"case changed LID":    strings.Replace(validTextBody, "@lid", "@LID", 1),
	} {
		t.Run(name, func(t *testing.T) {
			rec := verifiedFixtureRequest(router, http.MethodPost, verifiedPath, fixtureToken, []string{fixtureID}, body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status %d, want 400, body %s", rec.Code, rec.Body)
			}
		})
	}
	rec := verifiedFixtureRequest(router, http.MethodPost, verifiedPath, fixtureToken, []string{fixtureID}, validTextBody)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("no live client: status %d, want 503, body %s", rec.Code, rec.Body)
	}
}

func TestVerifiedTextRouteLimitsRequestBody(t *testing.T) {
	const maxBodyBytes = 64 << 10
	router := verifiedFixtureRouter(verifiedRouteSendSpy{
		verified: func(_ *send_service.VerifiedTextStruct, _ *instance_model.Instance) (*send_service.MessageSendStruct, error) {
			return &send_service.MessageSendStruct{}, nil
		},
	})
	for _, tc := range []struct {
		name string
		size int
		want int
	}{
		{"exactly at limit", maxBodyBytes, http.StatusOK},
		{"one byte beyond limit", maxBodyBytes + 1, http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := validTextBody + strings.Repeat(" ", tc.size-len(validTextBody))
			req := httptest.NewRequest(http.MethodPost, verifiedPath, strings.NewReader(body))
			req.ContentLength = -1
			req.Header.Set("apikey", fixtureToken)
			req.Header.Set(auth_middleware.ExpectedInstanceIDHeader, fixtureID)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status %d, want %d, body %s", rec.Code, tc.want, rec.Body)
			}
		})
	}
}

func TestVerifiedTextRoutePreservesExactInputAndResponse(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want int
		body string
	}{
		{"success", nil, http.StatusOK, `"message":"success"`},
		{"mismatch", send_service.ErrVerifiedTextMismatch, http.StatusConflict, `"code":"EVOLUTION_GO_RECIPIENT_MISMATCH"`},
		{"unproven", send_service.ErrVerifiedTextUnproven, http.StatusServiceUnavailable, `"code":"EVOLUTION_GO_RECIPIENT_UNAVAILABLE"`},
		{"uncertain send", errors.New("private send detail"), http.StatusInternalServerError, "verified text send failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := verifiedFixtureRouter(verifiedRouteSendSpy{
				verified: func(data *send_service.VerifiedTextStruct, instance *instance_model.Instance) (*send_service.MessageSendStruct, error) {
					if data.Number != "5511987654321" || data.ExpectedLID != "123456789@lid" || data.Text != "fixture" ||
						data.FormatJid == nil || !*data.FormatJid || instance.Id != fixtureID {
						t.Fatalf("unexpected verified input: %+v, instance %s", data, instance.Id)
					}
					return &send_service.MessageSendStruct{}, tc.err
				},
				legacy: func(data *send_service.TextStruct, _ *instance_model.Instance) (*send_service.MessageSendStruct, error) {
					if !strings.HasSuffix(data.Number, "@s.whatsapp.net") {
						t.Fatalf("legacy formatting middleware didn't run: %q", data.Number)
					}
					return &send_service.MessageSendStruct{}, nil
				},
			})
			rec := verifiedFixtureRequest(router, http.MethodPost, verifiedPath, fixtureToken, []string{fixtureID}, validTextBody)
			if rec.Code != tc.want || !strings.Contains(rec.Body.String(), tc.body) || strings.Contains(rec.Body.String(), "private send detail") {
				t.Fatalf("status %d, want %d, body %s", rec.Code, tc.want, rec.Body)
			}
			rec = verifiedFixtureRequest(router, http.MethodPost, "/send/text", fixtureToken, nil, validTextBody)
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"message":"success"`) {
				t.Fatalf("legacy status %d, want 200, body %s", rec.Code, rec.Body)
			}
		})
	}
}
