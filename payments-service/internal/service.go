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

func (s *Service) CreateAccount(ctx context.Context, userID string) error {
	return s.store.CreateAccount(ctx, userID)
}

func (s *Service) GetAccount(ctx context.Context, userID string) (*Account, error) {
	return s.store.GetAccount(ctx, userID)
}

func (s *Service) TopupAccount(ctx context.Context, userID string, amount int64) (*Account, error) {
	return s.store.CASTopup(ctx, userID, amount)
}

// InboxWorker обрабатывает PENDING строки из inbox.
func (s *Service) InboxWorker(ctx context.Context) {
	ticker := time.NewTicker(300 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.processInbox(ctx)
		}
	}
}

func (s *Service) processInbox(ctx context.Context) {
	tx, err := s.store.Pool().Begin(ctx)
	if err != nil {
		log.Printf("inbox begin tx: %v", err)
		return
	}
	defer tx.Rollback(ctx)

	msg, err := s.store.SelectOnePendingInbox(ctx, tx)
	if err != nil {
		// Нет PENDING записей или ошибка
		tx.Commit(ctx)
		return
	}

	var payload PaymentRequestPayload
	if err := json.Unmarshal([]byte(msg.Payload), &payload); err != nil {
		log.Printf("inbox bad payload: %v", err)
		tx.Commit(ctx)
		return
	}

	orderStatus, reason, err := s.store.ProcessInboxTx(ctx, tx, payload.OrderID, payload.UserID, payload.Amount)
	if err != nil {
		log.Printf("inbox process tx error: %v", err)
		return // откат, inbox остаётся PENDING, повторим
	}

	if orderStatus == "" {
		// CAS исчерпал попытки, откатываем — inbox остаётся PENDING
		log.Printf("inbox cas retries exhausted for order %s", payload.OrderID)
		return
	}

	if err := s.store.MarkInboxProcessed(ctx, tx, msg.ID); err != nil {
		log.Printf("inbox mark processed: %v", err)
		return
	}

	resultMsgID := generateID()
	resultPayload := map[string]string{
		"order_id": payload.OrderID,
		"user_id":  payload.UserID,
		"status":   orderStatus,
		"reason":   reason,
	}
	resultJSON, _ := json.Marshal(resultPayload)

	if err := s.store.InsertOutbox(ctx, tx, resultMsgID, "order.payment.result", string(resultJSON)); err != nil {
		log.Printf("inbox insert outbox: %v", err)
		return
	}

	if err := tx.Commit(ctx); err != nil {
		log.Printf("inbox commit: %v", err)
	}
}

// OutboxWorker отправляет PENDING записи из outbox в RabbitMQ.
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
		tx.Commit(ctx)
		return
	}

	for _, m := range messages {
		pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := s.broker.Publish(pubCtx, m.RoutingKey, m.MessageID, []byte(m.Payload))
		cancel()
		if err != nil {
			log.Printf("outbox publish failed (msg=%s): %v", m.MessageID, err)
			return
		}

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

// PaymentRequestConsumer читает из order.payment.requested и пишет в inbox.
func (s *Service) PaymentRequestConsumer(ctx context.Context) {
	deliveries, err := s.broker.Consume("order.payment.requested")
	if err != nil {
		log.Printf("payment request consumer: %v", err)
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-deliveries:
			if !ok {
				log.Printf("payment request channel closed, reconnecting...")
				time.Sleep(300 * time.Millisecond)
				deliveries, err = s.broker.Consume("order.payment.requested")
				if err != nil {
					log.Printf("reconnect: %v", err)
					return
				}
				continue
			}

			s.handlePaymentRequest(ctx, msg)
		}
	}
}

func (s *Service) handlePaymentRequest(ctx context.Context, msg amqp.Delivery) {
	var payload PaymentRequestPayload
	if err := json.Unmarshal(msg.Body, &payload); err != nil {
		log.Printf("bad payment request: %v", err)
		msg.Ack(false)
		return
	}

	// Используем ON CONFLICT (order_id) DO NOTHING для дедупликации
	err := s.store.InsertInbox(ctx, msg.MessageId, payload.OrderID, string(msg.Body))
	if err != nil {
		log.Printf("insert inbox error: %v", err)
		msg.Nack(false, true) // перекладём в очередь
		return
	}

	// Ack даже если дубль (ON CONFLICT DO NOTHING) — сообщение обработано
	msg.Ack(false)
}