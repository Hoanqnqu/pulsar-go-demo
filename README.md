# Pulsar Go CQRS Lab

A demonstration of **Apache Pulsar**, **MinIO** (Tiered Storage), and **PostgreSQL** integrated with **Golang** services using a CQRS pattern.

## Architecture

*   **Producer (API)**: Accepts HTTP requests -> Produces to `orders` topic (Avro Schema).
*   **Pulsar Function (Go)**: Consumes `orders` -> Simulates Fraud Check -> Output to `orders-verified`.
*   **Consumer (Worker)**: Consumes `orders` (or verified) -> Updates Postgres Read Model.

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
*   `cmd/api`: Producer REST API.
*   `cmd/consumer`: CQRS Read Model updater.
*   `cmd/function`: Pulsar Function logic.
*   `pkg/schema`: Detailed Avro schema definitions.
