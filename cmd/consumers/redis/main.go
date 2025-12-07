package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"pulsar-cqrs/pkg/schema"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/redis/go-redis/v9"
)

func main() {
	// 1. Connect to Redis
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		log.Fatalf("Could not connect to Redis: %v", err)
	}
	defer rdb.Close()
	log.Println("Connected to Redis")

	// 2. Connect to Pulsar
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL: "pulsar://localhost:6650",
	})
	if err != nil {
		log.Fatalf("Could not create Pulsar client: %v", err)
	}
	defer client.Close()

	// 3. Create Consumer (Key_Shared for scaling with ordering)
	consumer, err := client.Subscribe(pulsar.ConsumerOptions{
		Topic:            "persistent://public/default/orders-partitioned",
		SubscriptionName: "sub-redis",
		Type:             pulsar.KeyShared,
		Schema:           pulsar.NewAvroSchema(schema.OrderAvroSchema, nil),
	})
	if err != nil {
		log.Fatalf("Could not create Consumer: %v", err)
	}
	defer consumer.Close()

	log.Println("Redis Consumer running...")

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

		// Update Redis
		jsonBytes, _ := json.Marshal(event)
		key := fmt.Sprintf("order:%s", event.OrderID)
		err = rdb.Set(context.Background(), key, jsonBytes, 0).Err()

		if err != nil {
			log.Printf("Redis Error: %v", err)
			consumer.Nack(msg)
		} else {
			fmt.Printf("Redis Synced: %s\n", event.OrderID)
			consumer.Ack(msg)
		}
	}
}
