package internal

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Broker struct {
	conn          *amqp.Connection
	publishCh     *amqp.Channel
	publishMu     sync.Mutex
	consumeCh     *amqp.Channel
}

func NewBroker(rmqURL string) (*Broker, error) {
	var conn *amqp.Connection
	var err error

	for i := 0; i < 15; i++ {
		conn, err = amqp.Dial(rmqURL)
		if err == nil {
			break
		}
		log.Printf("waiting for rabbitmq (%d/15): %v", i+1, err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		return nil, fmt.Errorf("rabbitmq connection failed: %w", err)
	}

	publishCh, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("publish channel: %w", err)
	}

	consumeCh, err := conn.Channel()
	if err != nil {
		publishCh.Close()
		conn.Close()
		return nil, fmt.Errorf("consume channel: %w", err)
	}

	b := &Broker{
		conn:      conn,
		publishCh: publishCh,
		consumeCh: consumeCh,
	}

	// Объявляем очереди (durable)
	queues := []string{"order.payment.requested", "order.payment.result"}
	for _, q := range queues {
		_, err = b.publishCh.QueueDeclare(q, true, false, false, false, nil)
		if err != nil {
			b.Close()
			return nil, fmt.Errorf("queue declare %s: %w", q, err)
		}
	}

	return b, nil
}

func (b *Broker) Close() {
	b.publishCh.Close()
	b.consumeCh.Close()
	b.conn.Close()
}

// Publish отправляет сообщение в очередь. Потокобезопасно через mutex.
func (b *Broker) Publish(ctx context.Context, routingKey, messageID string, body []byte) error {
	b.publishMu.Lock()
	defer b.publishMu.Unlock()

	return b.publishCh.PublishWithContext(ctx, "", routingKey, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    messageID,
		Body:         body,
	})
}

// Consume подписывается на очередь. Возвращает канал для сообщений.
func (b *Broker) Consume(queue string) (<-chan amqp.Delivery, error) {
	// Объявляем очередь и на consume-канале (на случай, если консьюмер объявлен первым)
	_, err := b.consumeCh.QueueDeclare(queue, true, false, false, false, nil)
	if err != nil {
		return nil, fmt.Errorf("queue declare on consume channel: %w", err)
	}

	return b.consumeCh.Consume(queue, "", false, false, false, false, nil)
}