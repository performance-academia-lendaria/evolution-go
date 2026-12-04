package routes

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestCORSExposesTheDeletionReceiptLocation(t *testing.T) {
	router := gin.New()
	router.Use(CORS)
	router.DELETE("/fixture", func(ctx *gin.Context) {
		ctx.Header("Location", "/instance/qr-delete/fixture/receipt")
		ctx.Status(http.StatusAccepted)
	})
	request := httptest.NewRequest(http.MethodDelete, "/fixture", nil)
	request.Header.Set("Origin", "https://fixture.test")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusAccepted ||
		!strings.Contains(response.Header().Get("Access-Control-Expose-Headers"), "Location") ||
		response.Header().Get("Location") == "" {
		t.Fatal("the cross-origin response did not expose the receipt location")
	}
}

func TestCORSAllowsTheExpectedInstanceIDHeader(t *testing.T) {
	router := gin.New()
	router.Use(CORS)
	request := httptest.NewRequest(http.MethodOptions, "/send/text", nil)
	request.Header.Set("Origin", "https://fixture.test")
	request.Header.Set("Access-Control-Request-Method", http.MethodPost)
	request.Header.Set("Access-Control-Request-Headers", "apikey,x-evolution-instance-id")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	headers := strings.ToLower(response.Header().Get("Access-Control-Allow-Headers"))
	if !strings.Contains(headers, "x-evolution-instance-id") {
		t.Fatal("the cross-origin preflight did not allow the expected instance ID")
	}
}
