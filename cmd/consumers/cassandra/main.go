package main

import (
	"context"
	"fmt"
	"log"
	"pulsar-cqrs/pkg/schema"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/gocql/gocql"
)

func main() {
	// 1. Connect to Cassandra
	cluster := gocql.NewCluster("localhost")
	cluster.Port = 9042
	cluster.Keyspace = "system" // Connect to system first to create keyspace
	cluster.Consistency = gocql.Quorum
	session, err := cluster.CreateSession()
	if err != nil {
		log.Fatalf("Could not connect to Cassandra: %v", err)
	}

	// Create Keyspace
	if err := session.Query(`CREATE KEYSPACE IF NOT EXISTS cqrs WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`).Exec(); err != nil {
		log.Fatalf("Could not create keyspace: %v", err)
	}
	session.Close()

	// Connect to 'cqrs' keyspace
	cluster.Keyspace = "cqrs"
	session, err = cluster.CreateSession()
	if err != nil {
		log.Fatalf("Could not connect to Cassandra cqrs keyspace: %v", err)
	}
	defer session.Close()

	// Create Table
	if err := session.Query(`CREATE TABLE IF NOT EXISTS orders (order_id text PRIMARY KEY, user_id text, amount double, status text, updated_at timestamp)`).Exec(); err != nil {
		log.Fatalf("Could not create table: %v", err)
	}
	log.Println("Connected to Cassandra and Table ready")

	// 2. Connect to Pulsar
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL: "pulsar://localhost:6650",
	})
	if err != nil {
		log.Fatalf("Could not create Pulsar client: %v", err)
	}
	defer client.Close()

	// 3. Create Consumer (Key_Shared)
	consumer, err := client.Subscribe(pulsar.ConsumerOptions{
		Topic:            "persistent://public/default/orders-partitioned",
		SubscriptionName: "sub-cassandra",
		Type:             pulsar.KeyShared,
		Schema:           pulsar.NewAvroSchema(schema.OrderAvroSchema, nil),
	})
	if err != nil {
		log.Fatalf("Could not create Consumer: %v", err)
	}
	defer consumer.Close()

	log.Println("Cassandra Consumer running...")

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

		// Insert into Cassandra
		if err := session.Query(`INSERT INTO orders (order_id, user_id, amount, status, updated_at) VALUES (?, ?, ?, ?, toTimestamp(now()))`,
			event.OrderID, event.UserID, event.Amount, event.Status).Exec(); err != nil {
			log.Printf("Cassandra Error: %v", err)
			consumer.Nack(msg)
		} else {
			fmt.Printf("Cassandra Persisted: %s\n", event.OrderID)
			consumer.Ack(msg)
		}
	}
}
