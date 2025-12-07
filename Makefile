.PHONY: up down run stop verify clean logs

# Infrastructure
up:
	docker compose up -d

down:
	docker compose down

# App Management
run:
	@mkdir -p logs
	@echo "Starting Redis Consumer..."
	@go run cmd/consumers/redis/main.go > logs/consumer-redis.log 2>&1 & echo $$! > logs/consumer-redis.pid
	@echo "Starting Cassandra Consumer..."
	@go run cmd/consumers/cassandra/main.go > logs/consumer-cassandra.log 2>&1 & echo $$! > logs/consumer-cassandra.pid
	@echo "Starting Postgres Consumer..."
	@go run cmd/consumers/postgres/main.go > logs/consumer-postgres.log 2>&1 & echo $$! > logs/consumer-postgres.pid
	@echo "Starting Function..."
	@go run cmd/stream-processings/function/main.go > logs/function.log 2>&1 & echo $$! > logs/function.pid
	@echo "Starting API..."
	@go run cmd/producers/api/main.go > logs/api.log 2>&1 & echo $$! > logs/api.pid
	@echo "All services started."

stop:
	@if [ -f logs/consumer-redis.pid ]; then kill $$(cat logs/consumer-redis.pid) || true; rm logs/consumer-redis.pid; fi
	@if [ -f logs/consumer-cassandra.pid ]; then kill $$(cat logs/consumer-cassandra.pid) || true; rm logs/consumer-cassandra.pid; fi
	@if [ -f logs/consumer-postgres.pid ]; then kill $$(cat logs/consumer-postgres.pid) || true; rm logs/consumer-postgres.pid; fi
	@if [ -f logs/function.pid ]; then kill $$(cat logs/function.pid) || true; rm logs/function.pid; fi
	@if [ -f logs/api.pid ]; then kill $$(cat logs/api.pid) || true; rm logs/api.pid; fi
	@echo "Services stopped."

# Verification
verify:
	@echo "Waiting for API..."
	@sleep 2
	@echo "Sending Create Order Request..."
	@ORDER_ID=$$(curl -s -X POST http://localhost:8081/orders \
		-H "Content-Type: application/json" \
		-d '{"user_id": "user-verify", "amount": 555.00}' | jq -r '.order_id'); \
	echo "Created Order: $$ORDER_ID"; \
	echo "\nWaiting for processing..."; \
	sleep 5; \
	echo "---------------------------------------------------"; \
	echo "Verifying Redis (via API)..."; \
	curl -s http://localhost:8081/orders/$$ORDER_ID/redis | jq .; \
	echo "---------------------------------------------------"; \
	echo "Verifying Cassandra (via API)..."; \
	curl -s http://localhost:8081/orders/$$ORDER_ID/cassandra | jq .; \
	echo "---------------------------------------------------"; \
	echo "Verification Complete."

clean: stop
	rm -rf logs
