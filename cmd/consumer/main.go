package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/suilens/event-driven/internal/broker"
)

func main() {
	rabbitURL := getEnv("RABBITMQ_URL", "amqp://admin:admin123@localhost:5672/")

	conn, err := broker.NewConnection(rabbitURL)
	if err != nil {
		log.Fatalf("[consumer] gagal konek broker: %v", err)
	}
	defer conn.Close()

	if err := conn.Channel.Qos(1, 0, false); err != nil {
		log.Fatalf("[consumer] gagal set QoS: %v", err)
	}

	msgs, err := conn.Channel.Consume(
		broker.QueueName,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatalf("[consumer] gagal subscribe queue: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("[consumer] menunggu event dari queue=%s", broker.QueueName)

	for {
		select {
		case <-ctx.Done():
			log.Println("[consumer] shutdown diterima, berhenti dengan aman")
			return
		case msg, ok := <-msgs:
			if !ok {
				log.Println("[consumer] channel pesan ditutup")
				return
			}

			if err := processMessage(msg.Body); err != nil {
				log.Printf("[consumer] gagal proses event, message dibuang: %v", err)
				if nackErr := msg.Nack(false, false); nackErr != nil {
					log.Printf("[consumer] gagal NACK: %v", nackErr)
				}
				continue
			}

			if err := msg.Ack(false); err != nil {
				log.Printf("[consumer] gagal ACK: %v", err)
			}
		}
	}
}

func processMessage(body []byte) error {
	var event broker.LensEvent
	if err := json.Unmarshal(body, &event); err != nil {
		return err
	}

	log.Printf(
		"[consumer] event diterima -> type=%s lens=%s qty=%d waktu=%s",
		event.EventType,
		event.LensName,
		event.Quantity,
		event.Timestamp.Format(time.RFC3339),
	)

	// Simulasi proses bisnis inventory agar alur real-time terlihat saat demo.
	time.Sleep(700 * time.Millisecond)

	switch event.EventType {
	case broker.EventLensRented:
		log.Printf("[consumer] stok dikurangi untuk lens_id=%s sebanyak %d", event.LensID, event.Quantity)
	case broker.EventLensReturned:
		log.Printf("[consumer] stok ditambah untuk lens_id=%s sebanyak %d", event.LensID, event.Quantity)
	case broker.EventLensLowStock:
		log.Printf("[consumer] ALERT low stock untuk lens_id=%s", event.LensID)
	default:
		return fmt.Errorf("event_type tidak dikenal: %s", event.EventType)
	}

	return nil
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && strings.TrimSpace(value) != "" {
		return value
	}
	return fallback
}
