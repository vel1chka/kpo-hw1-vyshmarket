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
	CREATE TABLE IF NOT EXISTS accounts (
		user_id TEXT PRIMARY KEY,
		balance BIGINT NOT NULL DEFAULT 0 CHECK (balance >= 0),
		version BIGINT NOT NULL DEFAULT 0,
		created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
	);
	CREATE TABLE IF NOT EXISTS inbox (
		id BIGSERIAL PRIMARY KEY,
		message_id TEXT UNIQUE NOT NULL,
		order_id TEXT UNIQUE NOT NULL,
		payload JSONB NOT NULL,
		status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PROCESSED')),
		created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		processed_at TIMESTAMPTZ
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

func (s *Store) CreateAccount(ctx context.Context, userID string) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO accounts (user_id) VALUES ($1)`, userID)
	return err
}

func (s *Store) GetAccount(ctx context.Context, userID string) (*Account, error) {
	row := s.pool.QueryRow(ctx,
		`SELECT user_id, balance, version, created_at, updated_at FROM accounts WHERE user_id = $1`,
		userID)

	a := &Account{}
	err := row.Scan(&a.UserID, &a.Balance, &a.Version, &a.CreatedAt, &a.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("account not found")
	}
	return a, nil
}

// CAS-цикл пополнения счёта. До 10 попыток.
func (s *Store) CASTopup(ctx context.Context, userID string, amount int64) (*Account, error) {
	for i := 0; i < 10; i++ {
		row := s.pool.QueryRow(ctx,
			`SELECT balance, version FROM accounts WHERE user_id = $1`, userID)

		var balance, version int64
		err := row.Scan(&balance, &version)
		if err != nil {
			return nil, fmt.Errorf("account not found")
		}

		if balance > (1<<63-1)-amount {
			return nil, fmt.Errorf("balance overflow")
		}

		res, err := s.pool.Exec(ctx,
			`UPDATE accounts SET balance = balance + $1, version = version + 1, updated_at = now()
			 WHERE user_id = $2 AND version = $3`,
			amount, userID, version)
		if err != nil {
			return nil, err
		}
		if res.RowsAffected() == 1 {
			return s.GetAccount(ctx, userID)
		}
	}
	return nil, fmt.Errorf("too many concurrent operations")
}

func (s *Store) InsertInbox(ctx context.Context, messageID, orderID string, payload string) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO inbox (message_id, order_id, payload) VALUES ($1, $2, $3)
		 ON CONFLICT (order_id) DO NOTHING`,
		messageID, orderID, payload)
	return err
}

func (s *Store) SelectOnePendingInbox(ctx context.Context, tx pgx.Tx) (*InboxMessage, error) {
	row := tx.QueryRow(ctx,
		`SELECT id, message_id, order_id, payload, status, created_at, processed_at
		 FROM inbox WHERE status = 'PENDING' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`)

	m := &InboxMessage{}
	err := row.Scan(&m.ID, &m.MessageID, &m.OrderID, &m.Payload, &m.Status, &m.CreatedAt, &m.ProcessedAt)
	if err != nil {
		return nil, err
	}
	return m, nil
}

// Обрабатывает запись inbox: CAS-списание, обновление inbox, запись outbox.
func (s *Store) ProcessInboxTx(ctx context.Context, tx pgx.Tx, orderID, userID string, amount int64) (string, string, error) {
	for i := 0; i < 10; i++ {
		row := tx.QueryRow(ctx,
			`SELECT balance, version FROM accounts WHERE user_id = $1`, userID)

		var balance, version int64
		err := row.Scan(&balance, &version)
		if err != nil {
			return "FAILED", "account_not_found", nil
		}

		if balance < amount {
			return "FAILED", "insufficient_funds", nil
		}

		res, err := tx.Exec(ctx,
			`UPDATE accounts SET balance = balance - $1, version = version + 1, updated_at = now()
			 WHERE user_id = $2 AND version = $3 AND balance >= $1`,
			amount, userID, version)
		if err != nil {
			return "", "", err
		}
		if res.RowsAffected() == 1 {
			return "SUCCESS", "", nil
		}
	}

	return "", "", fmt.Errorf("cas retries exhausted")
}

func (s *Store) MarkInboxProcessed(ctx context.Context, tx pgx.Tx, inboxID int64) error {
	_, err := tx.Exec(ctx,
		`UPDATE inbox SET status = 'PROCESSED', processed_at = now() WHERE id = $1`, inboxID)
	return err
}

func (s *Store) InsertOutbox(ctx context.Context, tx pgx.Tx, messageID, routingKey, payload string) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO outbox (message_id, routing_key, payload) VALUES ($1, $2, $3)`,
		messageID, routingKey, payload)
	return err
}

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

