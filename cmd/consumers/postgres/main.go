package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"pulsar-cqrs/pkg/schema"

	"github.com/apache/pulsar-client-go/pulsar"
	_ "github.com/lib/pq"
)

func main() {
	// 1. Connect to Postgres
	connStr := "user=user password=password dbname=pulsar_cqrs sslmode=disable host=localhost port=5433"
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		log.Fatalf("Could not connect to DB: %v", err)
	}
	defer db.Close()

	// Initialize Table
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS orders_view (
			order_id VARCHAR(50) PRIMARY KEY,
			user_id VARCHAR(50),
			amount DECIMAL(10, 2),
			status VARCHAR(20),
			updated_at TIMESTAMP
		)
	`)
	if err != nil {
		log.Fatalf("Could not create table: %v", err)
	}

	// 2. Connect to Pulsar
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL: "pulsar://localhost:6650",
	})
	if err != nil {
		log.Fatalf("Could not create Pulsar client: %v", err)
	}
	defer client.Close()

	// 3. Create Consumer
	// We consume from "orders" (or "orders-verified" if passing through function)
	// For this demo, let's consume directly from "orders" to see immediate results,
	// or we can consume "orders-verified" if the function is running.
	// Let's consume "orders" for now to show the basic flow first.
	consumer, err := client.Subscribe(pulsar.ConsumerOptions{
		Topic:            "persistent://public/default/orders",
		SubscriptionName: "cqrs-read-model-sub-keyshared",
		Type:             pulsar.KeyShared,
		Schema:           pulsar.NewAvroSchema(schema.OrderAvroSchema, nil),
	})
	if err != nil {
		log.Fatalf("Could not create Consumer: %v", err)
	}
	defer consumer.Close()

	log.Println("Consumer running...")

	// 4. Consume Loop
	for {
		msg, err := consumer.Receive(context.Background())
		if err != nil {
			log.Printf("Consumer error: %v", err)
			continue
		}

		var event schema.OrderEvent
		if err := msg.GetSchemaValue(&event); err != nil {
			log.Printf("Error decoding message: %v", err)
			consumer.Nack(msg)
			continue
		}

		// Update Read Model (Upsert)
		_, err = db.Exec(`
			INSERT INTO orders_view (order_id, user_id, amount, status, updated_at)
			VALUES ($1, $2, $3, $4, NOW())
			ON CONFLICT (order_id) DO UPDATE 
			SET status = $4, updated_at = NOW()
		`, event.OrderID, event.UserID, event.Amount, event.Status)

		if err != nil {
			log.Printf("DB Error: %v", err)
			consumer.Nack(msg)
		} else {
			fmt.Printf("Processed Order: %s | Amount: %.2f\n", event.OrderID, event.Amount)
			consumer.Ack(msg)
		}
	}
}
