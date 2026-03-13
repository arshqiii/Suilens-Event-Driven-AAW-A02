package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Konstanta nama exchange, queue, dan routing key
const (
	ExchangeName      = "suilens.events"
	QueueName         = "suilens.inventory"
	EventLensRented   = "lens.rented"
	EventLensReturned = "lens.returned"
	EventLensLowStock = "lens.low_stock"
)

var validEventTypes = map[string]struct{}{
	EventLensRented:   {},
	EventLensReturned: {},
	EventLensLowStock: {},
}

// LensEvent adalah struktur data event yang dikirim lewat RabbitMQ.
// Setiap event di-serialize ke JSON sebelum dikirim ke broker.
type LensEvent struct {
	EventType string    `json:"event_type"`
	LensID    string    `json:"lens_id"`
	LensName  string    `json:"lens_name"`
	Quantity  int       `json:"quantity"`
	Timestamp time.Time `json:"timestamp"`
	Metadata  string    `json:"metadata,omitempty"`
}

// Connection membungkus koneksi AMQP dan channel aktif.
type Connection struct {
	conn    *amqp.Connection
	Channel *amqp.Channel
}

// IsValidEventType memvalidasi apakah event type termasuk routing key yang diizinkan.
func IsValidEventType(eventType string) bool {
	_, ok := validEventTypes[eventType]
	return ok
}

// NewConnection membuat koneksi baru ke RabbitMQ,
// lalu menyiapkan exchange dan queue yang dibutuhkan.
func NewConnection(url string) (*Connection, error) {
	// Konek ke RabbitMQ dengan retry, karena kadang RabbitMQ
	// butuh beberapa detik sampai benar-benar siap
	var conn *amqp.Connection
	var err error
	for i := 0; i < 5; i++ {
		conn, err = amqp.Dial(url)
		if err == nil {
			break
		}
		log.Printf("[broker] Koneksi gagal (percobaan %d/5), retry dalam 3 detik...", i+1)
		time.Sleep(3 * time.Second)
	}
	if err != nil {
		return nil, fmt.Errorf("gagal konek ke RabbitMQ: %w", err)
	}

	// Buat channel — semua operasi AMQP dilakukan lewat channel, bukan koneksi langsung
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("gagal membuat channel: %w", err)
	}

	// Deklarasi exchange bertipe "direct"
	// durable=true supaya exchange tidak hilang ketika RabbitMQ restart
	err = ch.ExchangeDeclare(
		ExchangeName,
		"direct",
		true,  // durable
		false, // auto-deleted
		false, // internal
		false, // no-wait
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("gagal deklarasi exchange: %w", err)
	}

	// Deklarasi queue
	// durable=true supaya pesan tidak hilang ketika RabbitMQ restart
	_, err = ch.QueueDeclare(
		QueueName,
		true,  // durable
		false, // delete when unused
		false, // exclusive
		false, // no-wait
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("gagal deklarasi queue: %w", err)
	}

	// Binding: hubungkan queue ke exchange untuk setiap routing key.
	// Artinya setiap event yang dikirim ke exchange "suilens.events"
	// dengan routing key yang terdaftar akan masuk ke queue "suilens.inventory"
	routingKeys := []string{EventLensRented, EventLensReturned, EventLensLowStock}
	for _, key := range routingKeys {
		err = ch.QueueBind(QueueName, key, ExchangeName, false, nil)
		if err != nil {
			return nil, fmt.Errorf("gagal binding queue untuk key %s: %w", key, err)
		}
	}

	log.Printf("[broker] Terhubung ke RabbitMQ. Exchange=%s Queue=%s", ExchangeName, QueueName)
	return &Connection{conn: conn, Channel: ch}, nil
}

// Publish mengirim satu event ke RabbitMQ.
// Event di-serialize ke JSON, lalu dikirim ke exchange dengan routing key
// sesuai EventType — RabbitMQ yang akan memutuskan queue tujuannya.
func (c *Connection) Publish(ctx context.Context, event LensEvent) error {
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("gagal marshal event: %w", err)
	}

	err = c.Channel.PublishWithContext(
		ctx,
		ExchangeName,    // exchange tujuan
		event.EventType, // routing key — menentukan queue mana yang menerima
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent, // pesan tidak hilang meski broker restart
			Timestamp:    time.Now(),
			Body:         body,
		},
	)
	if err != nil {
		return fmt.Errorf("gagal publish event: %w", err)
	}

	log.Printf("[broker] Event dikirim → type=%s lens=%s qty=%d",
		event.EventType, event.LensName, event.Quantity)
	return nil
}

// Close menutup channel dan koneksi dengan bersih.
func (c *Connection) Close() {
	if c.Channel != nil {
		c.Channel.Close()
	}
	if c.conn != nil {
		c.conn.Close()
	}
}
