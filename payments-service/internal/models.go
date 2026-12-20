package internal

import "time"

type Account struct {
	UserID    string    `json:"user_id"`
	Balance   int64     `json:"balance"`
	Version   int64     `json:"version"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type InboxMessage struct {
	ID          int64
	MessageID   string
	OrderID     string
	Payload     string
	Status      string
	CreatedAt   time.Time
	ProcessedAt *time.Time
}

type OutboxMessage struct {
	ID         int64
	MessageID  string
	RoutingKey string
	Payload    string
	Status     string
	CreatedAt  time.Time
	SentAt     *time.Time
}

type CreateAccountRequest struct {
	UserID string `json:"user_id"`
}

type TopupRequest struct {
	UserID string `json:"user_id"`
	Amount int64  `json:"amount"`
}

type PaymentRequestPayload struct {
	OrderID   string `json:"order_id"`
	UserID    string `json:"user_id"`
	Amount    int64  `json:"amount"`
	MessageID string `json:"message_id"`
}