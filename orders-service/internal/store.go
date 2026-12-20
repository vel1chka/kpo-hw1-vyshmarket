package internal

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(ctx context.Context, host, port, user, password, dbname string) (*Store, error) {
	dsn := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", user, password, host, port, dbname)

	var pool *pgxpool.Pool
	var err error

	for i := 0; i < 15; i++ {
		pool, err = pgxpool.New(ctx, dsn)
		if err == nil {
			conn, connErr := pool.Acquire(ctx)
			if connErr == nil {
				conn.Release()
				break
			}
			pool.Close()
			err = connErr
		}
		log.Printf("waiting for db (%d/15): %v", i+1, err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		return nil, fmt.Errorf("db connection failed: %w", err)
	}

	if err := migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migration failed: %w", err)
	}

	return &Store{pool: pool}, nil
}

func (s *Store) Close() {
	s.pool.Close()
}

func (s *Store) Pool() *pgxpool.Pool {
	return s.pool
}

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	schema := `
	CREATE TABLE IF NOT EXISTS orders (
		id TEXT PRIMARY KEY,
		user_id TEXT NOT NULL,
		amount BIGINT NOT NULL CHECK (amount > 0),
		description TEXT NOT NULL,
		status TEXT NOT NULL CHECK (status IN ('NEW', 'FINISHED', 'CANCELLED')),
		created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
	);
	CREATE TABLE IF NOT EXISTS outbox (
		id BIGSERIAL PRIMARY KEY,
		message_id TEXT UNIQUE NOT NULL,
		routing_key TEXT NOT NULL,
		payload JSONB NOT NULL,
		status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'SENT')),
		created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		sent_at TIMESTAMPTZ
	);`

	_, err := pool.Exec(ctx, schema)
	return err
}

func (s *Store) CreateOrder(ctx context.Context, orderID, userID string, amount int64, description string, messageID string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx,
		`INSERT INTO orders (id, user_id, amount, description, status) VALUES ($1, $2, $3, $4, 'NEW')`,
		orderID, userID, amount, description)
	if err != nil {
		return err
	}

	payload := fmt.Sprintf(`{"order_id":"%s","user_id":"%s","amount":%d,"message_id":"%s"}`,
		orderID, userID, amount, messageID)

	_, err = tx.Exec(ctx,
		`INSERT INTO outbox (message_id, routing_key, payload) VALUES ($1, 'order.payment.requested', $2)`,
		messageID, payload)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *Store) GetOrder(ctx context.Context, orderID string) (*Order, error) {
	row := s.pool.QueryRow(ctx,
		`SELECT id, user_id, amount, description, status, created_at, updated_at FROM orders WHERE id = $1`,
		orderID)

	o := &Order{}
	err := row.Scan(&o.ID, &o.UserID, &o.Amount, &o.Description, &o.Status, &o.CreatedAt, &o.UpdatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return o, nil
}

func (s *Store) ListOrders(ctx context.Context, userID string) ([]Order, error) {
	var rows pgx.Rows
	var err error

	if userID != "" {
		rows, err = s.pool.Query(ctx,
			`SELECT id, user_id, amount, description, status, created_at, updated_at FROM orders WHERE user_id = $1 ORDER BY created_at DESC`,
			userID)
	} else {
		rows, err = s.pool.Query(ctx,
			`SELECT id, user_id, amount, description, status, created_at, updated_at FROM orders ORDER BY created_at DESC`)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []Order
	for rows.Next() {
		var o Order
		if err := rows.Scan(&o.ID, &o.UserID, &o.Amount, &o.Description, &o.Status, &o.CreatedAt, &o.UpdatedAt); err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}
	if orders == nil {
		orders = []Order{}
	}
	return orders, nil
}

func (s *Store) UpdateOrderStatus(ctx context.Context, orderID, status string) (bool, error) {
	res, err := s.pool.Exec(ctx,
		`UPDATE orders SET status = $1, updated_at = now() WHERE id = $2 AND status = 'NEW'`,
		status, orderID)
	if err != nil {
		return false, err
	}
	return res.RowsAffected() > 0, nil
}

// SelectPendingOutbox блокирует пачку PENDING строк и возвращает их.
func (s *Store) SelectPendingOutbox(ctx context.Context, tx pgx.Tx, limit int) ([]OutboxMessage, error) {
	rows, err := tx.Query(ctx,
		`SELECT id, message_id, routing_key, payload, status, created_at, sent_at
		 FROM outbox WHERE status = 'PENDING' ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []OutboxMessage
	for rows.Next() {
		var m OutboxMessage
		if err := rows.Scan(&m.ID, &m.MessageID, &m.RoutingKey, &m.Payload, &m.Status, &m.CreatedAt, &m.SentAt); err != nil {
			return nil, err
		}
		messages = append(messages, m)
	}
	return messages, nil
}

