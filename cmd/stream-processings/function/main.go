package main

import (
	"context"
	"fmt"
	"log"
	"pulsar-cqrs/pkg/schema"

	"github.com/apache/pulsar-client-go/pulsar"
)

// This simulates a Pulsar Function logic: Input -> Process -> Output
func main() {
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL: "pulsar://localhost:6650",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// Input Consumer
	consumer, err := client.Subscribe(pulsar.ConsumerOptions{
		Topic:            "persistent://public/default/orders",
		SubscriptionName: "fraud-check-function",
		Type:             pulsar.KeyShared,
		Schema:           pulsar.NewAvroSchema(schema.OrderAvroSchema, nil),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer consumer.Close()

	// Output Producer (Fraud Verified)
	producer, err := client.CreateProducer(pulsar.ProducerOptions{
		Topic:  "persistent://public/default/orders-verified",
		Schema: pulsar.NewAvroSchema(schema.OrderAvroSchema, nil),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer producer.Close()

	log.Println("Fraud Check Function running...")

	for {
		msg, err := consumer.Receive(context.Background())
		if err != nil {
			log.Fatal(err)
		}

		var event schema.OrderEvent
		if err := msg.GetSchemaValue(&event); err != nil {
			consumer.Nack(msg)
			continue
		}

		// LOGIC: Fraud Check
		originalStatus := event.Status
		if event.Amount > 10000 {
			event.Status = "FRAUD_REVIEW"
			log.Printf("Order %s: High Value (%.2f) -> Mark as %s", event.OrderID, event.Amount, event.Status)
		} else {
			event.Status = "VERIFIED"
		}

		// Only produce downstream if status changed (or just always forward)
		// Here we forward everything to orders-verified
		producer.Send(context.Background(), &pulsar.ProducerMessage{
			Key:   event.OrderID,
			Value: event,
		})

		fmt.Printf("Processed: %s | %s -> %s\n", event.OrderID, originalStatus, event.Status)
		consumer.Ack(msg)
	}
}
