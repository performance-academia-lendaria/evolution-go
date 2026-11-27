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
