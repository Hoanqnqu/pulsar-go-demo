package schema

type OrderEvent struct {
	OrderID   string  `avro:"order_id" json:"order_id"`
	UserID    string  `avro:"user_id" json:"user_id"`
	Amount    float64 `avro:"amount" json:"amount"`
	Status    string  `avro:"status" json:"status"`
	Timestamp int64   `avro:"timestamp" json:"timestamp"`
}

var OrderAvroSchema = `{
  "type": "record",
  "name": "OrderEvent",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "user_id", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "status", "type": "string"},
    {"name": "timestamp", "type": "long"}
  ]
}`
