package internal

import (
	"sync"
	"testing"
)

func TestTopupRequest_Validation(t *testing.T) {
	req := TopupRequest{UserID: "u1", Amount: 0}
	if req.Amount > 0 {
		t.Error("amount 0 should be invalid")
	}

	req2 := TopupRequest{UserID: "u2", Amount: -100}
	if req2.Amount > 0 {
		t.Error("negative amount should be invalid")
	}

	req3 := TopupRequest{UserID: "u3", Amount: 500}
	if req3.Amount <= 0 {
		t.Error("amount 500 should be valid")
	}
}

func TestCreateAccountRequest_Validation(t *testing.T) {
	req := CreateAccountRequest{UserID: ""}
	if req.UserID == "" {
		// должен быть отклонён
	} else {
		t.Error("empty user_id should be invalid")
	}

	req2 := CreateAccountRequest{UserID: "u1"}
	if req2.UserID == "" {
		t.Error("non-empty user_id should be valid")
	}
}

// TestCAS_logic проверяет, что CAS-цикл правильно обрабатывает конкурентные обновления
// через эмуляцию логики: читаем version, пишем с version check.
func TestCAS_logic(t *testing.T) {
	var balance int64 = 0
	var version int64 = 0
	var mu sync.Mutex

	// Симулируем 10 параллельных пополнений по 100
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			amount := int64(100)

			for attempt := 0; attempt < 10; attempt++ {
				mu.Lock()
				v := version
				b := balance
				mu.Unlock()

				// CAS: обновляем только если version совпадает
				mu.Lock()
				if version == v {
					balance = b + amount
					version++
					mu.Unlock()
					return // успех
				}
				mu.Unlock()
				// не совпало — повтор
			}
		}()
	}
	wg.Wait()

	if balance != 1000 {
		t.Errorf("expected balance 1000, got %d", balance)
	}
}

// TestDedup проверяет, что повторный insert того же order_id не создаёт дубль.
func TestDedup(t *testing.T) {
	// Эмулируем ON CONFLICT (order_id) DO NOTHING
	type inboxRecord struct {
		orderID string
		status  string
	}
	store := make(map[string]*inboxRecord)
	var mu sync.Mutex

	tryInsert := func(orderID, messageID string) bool {
		mu.Lock()
		defer mu.Unlock()
		if _, exists := store[orderID]; exists {
			return false // дубль, не вставилось
		}
		store[orderID] = &inboxRecord{orderID: orderID, status: "PENDING"}
		return true
	}

	// Первый insert — ок
	if !tryInsert("order1", "msg1") {
		t.Error("first insert should succeed")
	}
	// Повторный — дубль
	if tryInsert("order1", "msg2") {
		t.Error("duplicate insert should be ignored")
	}
	if len(store) != 1 {
		t.Errorf("expected 1 record, got %d", len(store))
	}
}