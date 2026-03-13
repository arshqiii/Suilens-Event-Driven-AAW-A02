package main

import (
	"context"
	"log"
	"os"
	"strings"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/suilens/event-driven/internal/broker"
)

type publishRequest struct {
	EventType string `json:"event_type"`
	LensID    string `json:"lens_id"`
	LensName  string `json:"lens_name"`
	Quantity  int    `json:"quantity"`
	Metadata  string `json:"metadata"`
}

func main() {
	rabbitURL := getEnv("RABBITMQ_URL", "amqp://admin:admin123@localhost:5672/")
	port := getEnv("PRODUCER_PORT", "3000")

	conn, err := broker.NewConnection(rabbitURL)
	if err != nil {
		log.Fatalf("[producer] gagal konek broker: %v", err)
	}
	defer conn.Close()

	app := fiber.New()

	app.Get("/health", func(c *fiber.Ctx) error {
		return c.JSON(fiber.Map{"status": "ok", "service": "producer"})
	})

	app.Post("/events", publishEventHandler(conn, ""))
	app.Post("/events/rent", publishEventHandler(conn, broker.EventLensRented))
	app.Post("/events/return", publishEventHandler(conn, broker.EventLensReturned))
	app.Post("/events/low-stock", publishEventHandler(conn, broker.EventLensLowStock))

	log.Printf("[producer] berjalan di http://localhost:%s", port)
	log.Fatal(app.Listen(":" + port))
}

func publishEventHandler(conn *broker.Connection, forcedEventType string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		var req publishRequest
		if err := c.BodyParser(&req); err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": "payload JSON tidak valid",
			})
		}

		req.LensID = strings.TrimSpace(req.LensID)
		req.LensName = strings.TrimSpace(req.LensName)
		req.EventType = strings.TrimSpace(req.EventType)

		if forcedEventType != "" {
			req.EventType = forcedEventType
		}

		if req.LensID == "" || req.LensName == "" {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": "lens_id dan lens_name wajib diisi",
			})
		}
		if req.Quantity <= 0 {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": "quantity harus lebih dari 0",
			})
		}
		if !broker.IsValidEventType(req.EventType) {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": "event_type tidak dikenali",
				"allowed": []string{
					broker.EventLensRented,
					broker.EventLensReturned,
					broker.EventLensLowStock,
				},
			})
		}

		event := broker.LensEvent{
			EventType: req.EventType,
			LensID:    req.LensID,
			LensName:  req.LensName,
			Quantity:  req.Quantity,
			Timestamp: time.Now().UTC(),
			Metadata:  req.Metadata,
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := conn.Publish(ctx, event); err != nil {
			return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": err.Error(),
			})
		}

		return c.Status(fiber.StatusAccepted).JSON(fiber.Map{
			"status":      "accepted",
			"exchange":    broker.ExchangeName,
			"queue":       broker.QueueName,
			"routing_key": event.EventType,
			"event":       event,
		})
	}
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && strings.TrimSpace(value) != "" {
		return value
	}
	return fallback
}
