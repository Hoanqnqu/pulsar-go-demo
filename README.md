# Pulsar Go CQRS Lab

A demonstration of **Apache Pulsar**, **MinIO** (Tiered Storage), and **PostgreSQL** integrated with **Golang** services using a CQRS pattern.

## Architecture
```mermaid
graph TD
    User[Clients] -->|POST /orders| API[Producer API]
    User -->|GET /orders/:id/redis| API
    User -->|GET /orders/:id/cassandra| API

    subgraph Producers
        API
    end

    API -->|Produce| Pulsar{Pulsar Broker}
    
    subgraph Stream Processing
        Pulsar -->|Partition 0..5| Topic[Topic: orders-partitioned]
        Topic -->|Sub: shared| Func[Stream Function]
    end

    subgraph Consumers
        Topic -->|Sub: sub-postgres| C_PG[Consumer Postgres]
        Topic -->|Sub: sub-redis| C_Redis[Consumer Redis]
        Topic -->|Sub: sub-cassandra| C_Cass[Consumer Cassandra]
    end

    subgraph Storage
        C_PG -->|Upsert| DB_PG[(PostgreSQL)]
        C_Redis -->|Set Key| DB_Redis[(Redis)]
        C_Cass -->|Insert| DB_Cass[(Cassandra)]
        
        API -.->|Read| DB_Redis
        API -.->|Read| DB_Cass
    end
```

This project demonstrates a **CQRS** (Command Query Responsibility Segregation) pattern using **Apache Pulsar** as the event backbone.

*   **Producers**: Go API that ingests orders and produces events to a partitioned Pulsar topic.
*   **Consumers**: Multiple independently scalable consumers employing `Key_Shared` subscriptions for ordering.
    *   **Redis**: High-speed caching.
    *   **Cassandra**: Durable, high-volume event storage.
    *   **PostgreSQL**: Relational read model.

## Prerequisites

*   Docker & Docker Compose
*   Go 1.25+

## Getting Started

Using the `Makefile` for easy management.

### 1. Start Infrastructure
Start Pulsar, MinIO, and Postgres:
```bash
make up
```
*   **Pulsar**: `localhost:6650` (Console: `8080`)
*   **MinIO Console**: `http://localhost:19090` (User/Pass: `minioadmin` / `minioadmin`)
*   **Postgres**: `localhost:5433`

### 2. Run Applications
Start the API, Function, and Consumer in the background:
```bash
make run
```
Logs are written to `./logs/`.

### 3. Verify System
Send a test request and check the database:
```bash
make verify
```

### 4. Stop Applications
Stop the Go services:
```bash
make stop
```

### 5. Cleanup
Stop containers:
```bash
make down
```

## Directory Structure
*   `cmd/producers/api`: HTTP REST API Producer.
*   `cmd/consumers`:
    *   `postgres`: Original CQRS Read Model updater.
    *   `redis`: Consumer for Redis caching.
    *   `cassandra`: Consumer for Cassandra storage.
*   `cmd/stream-processings/function`: Pulsar Function logic.
*   `pkg/schema`: Clean Avro schema definitions.
