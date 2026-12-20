package internal

import (
	"encoding/json"
	"log"
	"net/http"
	"strings"
)

type Handler struct {
	svc *Service
}

func NewHandler(svc *Service) *Handler {
	return &Handler{svc: svc}
}

func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (h *Handler) HandleAccounts(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req CreateAccountRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	if req.UserID == "" {
		http.Error(w, "user_id is required", http.StatusBadRequest)
		return
	}

	err := h.svc.CreateAccount(r.Context(), req.UserID)
	if err != nil {
		errStr := err.Error()
		// Проверяем на конфликт (дубликат ключа)
		if strings.Contains(errStr, "duplicate key") || strings.Contains(errStr, "unique") {
			http.Error(w, "account already exists", http.StatusConflict)
			return
		}
		log.Printf("create account: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(map[string]string{"user_id": req.UserID})
}

func (h *Handler) HandleTopup(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req TopupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	if req.UserID == "" || req.Amount <= 0 {
		http.Error(w, "user_id and amount > 0 are required", http.StatusBadRequest)
		return
	}

	account, err := h.svc.TopupAccount(r.Context(), req.UserID, req.Amount)
	if err != nil {
		errStr := err.Error()
		if strings.Contains(errStr, "account not found") {
			http.Error(w, "account not found", http.StatusNotFound)
			return
		}
		if strings.Contains(errStr, "too many concurrent") {
			http.Error(w, "conflict: too many concurrent operations", http.StatusConflict)
			return
		}
		log.Printf("topup: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(account)
}

func (h *Handler) HandleBalance(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// path: /payments/accounts/{user_id}/balance
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/payments/accounts/"), "/")
	if len(parts) != 2 || parts[1] != "balance" {
		http.NotFound(w, r)
		return
	}

	userID := parts[0]
	if userID == "" {
		http.NotFound(w, r)
		return
	}

	account, err := h.svc.GetAccount(r.Context(), userID)
	if err != nil {
		if strings.Contains(err.Error(), "not found") {
			http.NotFound(w, r)
			return
		}
		log.Printf("get balance: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(account)
}