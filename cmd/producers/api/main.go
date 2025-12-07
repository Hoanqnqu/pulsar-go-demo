package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"pulsar-cqrs/pkg/logger"
	"pulsar-cqrs/pkg/schema"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/gin-gonic/gin"
	"github.com/gocql/gocql"
	"github.com/redis/go-redis/v9"
)

func main() {
	defer func() {
		if r := recover(); r != nil {
			logger.LogError(fmt.Errorf("panic recovered: %v", r), "Critical Application Failure")
		}
	}()

	// 1. Connect to Redis
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		log.Printf("Warning: Could not connect to Redis: %v", err)
	}
	defer rdb.Close()

	// 2. Connect to Cassandra
	cluster := gocql.NewCluster("localhost")
	cluster.Port = 9042
	cluster.Keyspace = "cqrs"
	cluster.Consistency = gocql.Quorum
	session, err := cluster.CreateSession()
	if err != nil {
		log.Printf("Warning: Could not connect to Cassandra: %v", err)
	}
	defer session.Close()

	// 3. Connect to Pulsar
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL:               "pulsar://localhost:6650",
		OperationTimeout:  30 * time.Second,
		ConnectionTimeout: 30 * time.Second,
	})
	if err != nil {
		log.Fatalf("Could not create Pulsar client: %v", err)
	}
	defer client.Close()

	// 4. Create Producer with Avro Schema
	producer, err := client.CreateProducer(pulsar.ProducerOptions{
		Topic:                   "persistent://public/default/orders-partitioned",
		Schema:                  pulsar.NewAvroSchema(schema.OrderAvroSchema, nil),
		BatchingMaxPublishDelay: 10 * time.Millisecond,
		BatchingMaxMessages:     100,
	})
	if err != nil {
		log.Fatalf("Could not create Producer: %v", err)
	}
	defer producer.Close()

	// 5. Setup API Server
	r := gin.Default()

	// READ: Redis
	r.GET("/orders/:id/redis", func(c *gin.Context) {
		id := c.Param("id")
		key := fmt.Sprintf("order:%s", id)
		val, err := rdb.Get(context.Background(), key).Result()
		if err == redis.Nil {
			c.JSON(http.StatusNotFound, gin.H{"error": "Order not found in Redis"})
			return
		} else if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		var order schema.OrderEvent
		json.Unmarshal([]byte(val), &order)
		c.JSON(http.StatusOK, order)
	})

	// READ: Cassandra
	r.GET("/orders/:id/cassandra", func(c *gin.Context) {
		id := c.Param("id")
		var orderID, userID, status string
		var amount float64
		var updatedAt time.Time

		if err := session.Query(`SELECT order_id, user_id, amount, status, updated_at FROM orders WHERE order_id = ?`,
			id).Scan(&orderID, &userID, &amount, &status, &updatedAt); err != nil {
			if err == gocql.ErrNotFound {
				c.JSON(http.StatusNotFound, gin.H{"error": "Order not found in Cassandra"})
			} else {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			}
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"order_id":   orderID,
			"user_id":    userID,
			"amount":     amount,
			"status":     status,
			"updated_at": updatedAt,
			"source":     "cassandra",
		})
	})

	// WRITE: Create Order
	r.POST("/orders", func(c *gin.Context) {
		var req struct {
			UserID string  `json:"user_id"`
			Amount float64 `json:"amount"`
		}
		if err := c.BindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		// Create Event
		orderID := fmt.Sprintf("ord-%d", time.Now().UnixNano())
		event := schema.OrderEvent{
			OrderID:   orderID,
			UserID:    req.UserID,
			Amount:    req.Amount,
			Status:    "CREATED",
			Timestamp: time.Now().UnixMilli(),
		}

		// Produce Message Async
		resultChan := make(chan struct {
			MsgID pulsar.MessageID
			Err   error
		})

		producer.SendAsync(context.Background(), &pulsar.ProducerMessage{
			Key:   orderID,
			Value: event,
		}, func(id pulsar.MessageID, msg *pulsar.ProducerMessage, err error) {
			resultChan <- struct {
				MsgID pulsar.MessageID
				Err   error
			}{MsgID: id, Err: err}
		})

		// Wait for result
		result := <-resultChan

		if result.Err != nil {
			logger.LogError(result.Err, "Failed to produce message to Pulsar")
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to send message"})
			return
		}

		c.JSON(http.StatusCreated, gin.H{
			"message":  "Order created",
			"order_id": orderID,
			"msg_id":   fmt.Sprintf("%x", result.MsgID.Serialize()),
		})
	})

	log.Println("Producer API running on :8081")
	r.Run(":8081")
}
