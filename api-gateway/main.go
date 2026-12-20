package main

import (
	"encoding/json"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"time"
)

var ordersURL, paymentsURL string

func main() {
	ordersURL = os.Getenv("ORDERS_SERVICE_URL")
	if ordersURL == "" {
		ordersURL = "http://127.0.0.1:8082"
	}
	paymentsURL = os.Getenv("PAYMENTS_SERVICE_URL")
	if paymentsURL == "" {
		paymentsURL = "http://127.0.0.1:8081"
	}

	ordersTarget, _ := url.Parse(ordersURL)
	paymentsTarget, _ := url.Parse(paymentsURL)

	ordersProxy := httputil.NewSingleHostReverseProxy(ordersTarget)
	paymentsProxy := httputil.NewSingleHostReverseProxy(paymentsTarget)

	ordersProxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("orders proxy error: %v", err)
		writeServiceUnavailable(w, "orders-service")
	}
	paymentsProxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		log.Printf("payments proxy error: %v", err)
		writeServiceUnavailable(w, "payments-service")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", corsMiddleware(healthHandler))
	mux.HandleFunc("/", corsMiddleware(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if path == "/orders" || strings.HasPrefix(path, "/orders/") {
			ordersProxy.ServeHTTP(w, r)
		} else if path == "/payments/accounts" || path == "/payments/accounts/topup" || strings.HasPrefix(path, "/payments/accounts/") {
			paymentsProxy.ServeHTTP(w, r)
		} else {
			http.NotFound(w, r)
		}
	}))

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Printf("api-gateway listening on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, mux))
}

func corsMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Accept")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		next(w, r)
	}
}

func writeServiceUnavailable(w http.ResponseWriter, service string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	json.NewEncoder(w).Encode(map[string]string{
		"error":   "service_unavailable",
		"service": service,
	})
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	client := &http.Client{Timeout: 3 * time.Second}

	ordersOK := false
	paymentsOK := false

	if resp, err := client.Get(ordersURL + "/health"); err == nil && resp.StatusCode == 200 {
		ordersOK = true
		resp.Body.Close()
	} else if err != nil {
		log.Printf("orders health check failed: %v", err)
	} else if resp != nil {
		resp.Body.Close()
	}

	if resp, err := client.Get(paymentsURL + "/health"); err == nil && resp.StatusCode == 200 {
		paymentsOK = true
		resp.Body.Close()
	} else if err != nil {
		log.Printf("payments health check failed: %v", err)
	} else if resp != nil {
		resp.Body.Close()
	}

	w.Header().Set("Content-Type", "application/json")
	if ordersOK && paymentsOK {
		json.NewEncoder(w).Encode(map[string]interface{}{
			"status":   "ok",
			"orders":   "healthy",
			"payments": "healthy",
		})
	} else {
		status := http.StatusServiceUnavailable
		resp := map[string]interface{}{
			"status":   "degraded",
			"orders":   "unhealthy",
			"payments": "unhealthy",
		}
		if ordersOK {
			resp["orders"] = "healthy"
		}
		if paymentsOK {
			resp["payments"] = "healthy"
		}
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(resp)
	}
}