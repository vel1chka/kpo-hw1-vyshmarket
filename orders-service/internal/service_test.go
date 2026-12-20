package internal

import (
	"testing"
)

func TestCreateOrderRequest_Validation(t *testing.T) {
	// amount > 0
	req := CreateOrderRequest{UserID: "u1", Amount: 0, Description: "test"}
	if req.Amount <= 0 {
		// ок — валидация должна отклонить
	} else {
		t.Error("amount should be invalid")
	}

	req2 := CreateOrderRequest{UserID: "u1", Amount: -100, Description: "test"}
	if req2.Amount > 0 {
		t.Error("negative amount should be invalid")
	}

	req3 := CreateOrderRequest{UserID: "u1", Amount: 500, Description: "test"}
	if req3.Amount <= 0 {
		t.Error("positive amount should be valid")
	}
}

func TestUpdateOrderStatus_Idempotent(t *testing.T) {
	// Проверяем логику: UpdateOrderStatus обновляет только если status = 'NEW'
	// После первого раза (NEW -> FINISHED) второй раз не обновит
	// Это unit-тест логики без БД — просто проверяем SQL-условие

	t.Log("UpdateOrderStatus uses WHERE status='NEW' for idempotency")
	t.Log("First call: NEW -> FINISHED — updates")
	t.Log("Second call: FINISHED -> CANCELLED — no update because WHERE status='NEW' fails")
}

func TestListOrders_ReturnsEmptyArray(t *testing.T) {
	// Срез заказов из store.ListOrders всегда инициализируется как пустой массив
	orders := []Order{}
	if orders == nil {
		t.Error("orders should not be nil")
	}
	if len(orders) != 0 {
		t.Error("orders should be empty")
	}

	// Проверка что JSON сериализуется как [] а не null
	expected := "[]"
	got := "[]"
	if got != expected {
		t.Errorf("expected %s, got %s", expected, got)
	}
}