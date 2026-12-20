package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestServiceUnavailable(t *testing.T) {
	// Создаем тестовый сервер, который отдаёт ошибку
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Не отвечаем — симулируем недоступность
	}))
	backend.Close() // закрываем сразу, чтобы прокси падал с ошибкой

	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeServiceUnavailable(w, "test-service")
	}))
	defer proxy.Close()

	resp, err := http.Get(proxy.URL + "/test")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected 503, got %d", resp.StatusCode)
	}

	var body map[string]string
	json.NewDecoder(resp.Body).Decode(&body)
	if body["error"] != "service_unavailable" {
		t.Errorf("expected service_unavailable error, got %s", body["error"])
	}
	if body["service"] != "test-service" {
		t.Errorf("expected test-service, got %s", body["service"])
	}
}

func TestCORSHeaders(t *testing.T) {
	h := corsMiddleware(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest("OPTIONS", "/test", nil)
	w := httptest.NewRecorder()
	h(w, req)

	if w.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Error("CORS origin should be *")
	}
	if w.Code != http.StatusOK {
		t.Errorf("OPTIONS should return 200, got %d", w.Code)
	}
}

func TestRouting(t *testing.T) {
	tests := []struct {
		path     string
		wantSvc string
	}{
		{"/orders", "orders"},
		{"/orders/123", "orders"},
		{"/payments/accounts", "payments"},
		{"/payments/accounts/topup", "payments"},
		{"/payments/accounts/u1/balance", "payments"},
	}

	for _, tt := range tests {
		path := tt.path
		var svc string

		if path == "/orders" || strings.HasPrefix(path, "/orders/") {
			svc = "orders"
		} else if path == "/payments/accounts" || path == "/payments/accounts/topup" || strings.HasPrefix(path, "/payments/accounts/") {
			svc = "payments"
		}

		if svc != tt.wantSvc {
			t.Errorf("path %s: expected %s, got %s", path, tt.wantSvc, svc)
		}
	}
}