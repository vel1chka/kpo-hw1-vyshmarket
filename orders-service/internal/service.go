package internal

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Service struct {
	store  *Store
	broker *Broker
}

func NewService(store *Store, broker *Broker) *Service {
	return &Service{store: store, broker: broker}
}

func generateID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Service) CreateOrder(ctx context.Context, userID string, amount int64, description string) (*Order, error) {
	orderID := generateID()
	messageID := generateID()

	err := s.store.CreateOrder(ctx, orderID, userID, amount, description, messageID)
	if err != nil {
		return nil, err
	}

	return s.store.GetOrder(ctx, orderID)
}

func (s *Service) GetOrder(ctx context.Context, orderID string) (*Order, error) {
	return s.store.GetOrder(ctx, orderID)
}

func (s *Service) ListOrders(ctx context.Context, userID string) ([]Order, error) {
	return s.store.ListOrders(ctx, userID)
}

// OutboxWorker читает PENDING строки из outbox, публикует в RabbitMQ и помечает SENT.
func (s *Service) OutboxWorker(ctx context.Context) {
	ticker := time.NewTicker(300 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.processOutbox(ctx)
		}
	}
}

func (s *Service) processOutbox(ctx context.Context) {
	tx, err := s.store.Pool().Begin(ctx)
	if err != nil {
		log.Printf("outbox begin tx: %v", err)
		return
	}
	defer tx.Rollback(ctx)

	messages, err := s.store.SelectPendingOutbox(ctx, tx, 20)
	if err != nil {
		log.Printf("outbox select: %v", err)
		return
	}

	if len(messages) == 0 {
		// нечего отправлять, коммит пустой транзакции
		tx.Commit(ctx)
		return
	}

	// Публикуем каждое сообщение с таймаутом 5 секунд
	for _, m := range messages {
		pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := s.broker.Publish(pubCtx, m.RoutingKey, m.MessageID, []byte(m.Payload))
		cancel()
		if err != nil {
			log.Printf("outbox publish failed (msg=%s): %v", m.MessageID, err)
			return // откатим транзакцию — записи не помечаются SENT
		}

		// Помечаем как SENT
		res, err := tx.Exec(ctx,
			`UPDATE outbox SET status = 'SENT', sent_at = now() WHERE id = $1 AND status = 'PENDING'`, m.ID)
		if err != nil {
			log.Printf("outbox mark sent: %v", err)
			return
		}
		if res.RowsAffected() == 0 {
			log.Printf("outbox row %d already sent", m.ID)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		log.Printf("outbox commit: %v", err)
	}
}

// PaymentResultConsumer читает из order.payment.result и обновляет статус заказа.
func (s *Service) PaymentResultConsumer(ctx context.Context) {
	deliveries, err := s.broker.Consume("order.payment.result")
	if err != nil {
		log.Printf("payment result consumer: %v", err)
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-deliveries:
			if !ok {
				log.Printf("payment result channel closed, reconnecting...")
				// Переподключаемся
				time.Sleep(300 * time.Millisecond)
				deliveries, err = s.broker.Consume("order.payment.result")
				if err != nil {
					log.Printf("reconnect: %v", err)
					return
				}
				continue
			}

			s.handlePaymentResult(ctx, msg)
		}
	}
}

type paymentResultPayload struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Status  string `json:"status"`
	Reason  string `json:"reason"`
}

func (s *Service) handlePaymentResult(ctx context.Context, msg amqp.Delivery) {
	var payload paymentResultPayload
	if err := json.Unmarshal(msg.Body, &payload); err != nil {
		log.Printf("bad payment result: %v", err)
		msg.Ack(false) // плохое сообщение — акаем, чтобы не зависало
		return
	}

	orderStatus := "FINISHED"
	if payload.Status == "FAILED" {
		orderStatus = "CANCELLED"
	}

	_, err := s.store.UpdateOrderStatus(ctx, payload.OrderID, orderStatus)
	if err != nil {
		log.Printf("update order %s status: %v", payload.OrderID, err)
		msg.Nack(false, true) // вернём в очередь
		return
	}

	msg.Ack(false)
}