# ShopFlow — Interview-Prep Distributed System in Go

A production-quality distributed order management system demonstrating **REST**, **gRPC**, **Kafka**, **RabbitMQ**, **PostgreSQL**, **Redis**, and **MongoDB** together in one cohesive project.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        Clients (HTTP)                        │
└──────────────────────────┬──────────────────────────────────┘
                           │ REST (port 8080)
                  ┌────────▼────────┐
                  │    cmd/api      │  ← REST API gateway
                  │  (Chi router)   │    JWT auth, Redis rate limit
                  └──┬─────────┬───┘
                     │         │
              Kafka  │         │  gRPC
            publish  │         │  (port 50051)
                     │    ┌────▼──────────────┐
                     │    │ cmd/order-service │  ← Internal gRPC server
                     │    │  (interceptors,   │    server streaming
                     │    │   server-stream)  │
                     │    └────────────────────┘
                     │
          ┌──────────▼─────────────┐
          │      cmd/worker        │  ← Background worker
          │  Kafka consumer group  │    processes events
          │  RabbitMQ consumer     │    sends notifications
          └────────────────────────┘

Data Stores:
  PostgreSQL  — users, orders (ACID transactions, migrations)
  Redis       — cache-aside, rate limiting, pub/sub, sorted sets
  MongoDB     — product catalog (aggregation pipelines, text search)

Message Brokers:
  Kafka       — order event stream (partitioned, consumer groups, DLQ)
  RabbitMQ    — notifications (direct/fanout/topic exchanges, DLX)
```

---

## Quick Start

### 1. Start infrastructure
```bash
make infra-up
```

### 2. Run database migrations
```bash
make migrate-up
```

### 3. Generate gRPC code
```bash
# Install protoc tools first (one-time):
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

make proto
```

### 4. Install Go dependencies
```bash
make tidy
```

### 5. Start all services (3 terminals)
```bash
make run-order-service   # terminal 1 — gRPC on :50051
make run-api             # terminal 2 — REST on :8080
make run-worker          # terminal 3 — Kafka + RabbitMQ worker
```

---

## REST API Reference

| Method | Endpoint                       | Auth     | Description                        |
|--------|--------------------------------|----------|------------------------------------|
| POST   | `/auth/register`               | —        | Register a new user                |
| POST   | `/auth/login`                  | —        | Login, get JWT                     |
| GET    | `/products?category=X`         | —        | List products (MongoDB)            |
| GET    | `/products/search?q=X`         | —        | Full-text search (MongoDB)         |
| GET    | `/products/stats`              | —        | Category aggregation (MongoDB)     |
| POST   | `/orders`                      | Bearer   | Create order → Kafka event         |
| GET    | `/orders`                      | Bearer   | List my orders (Redis cache)       |
| GET    | `/orders/{id}`                 | Bearer   | Get order (Redis cache-aside)      |
| PATCH  | `/orders/{id}/status`          | Admin    | Update status → RabbitMQ event     |
| GET    | `/health`                      | —        | Health check                       |

### Example: Register & Create Order
```bash
# Register
curl -X POST http://localhost:8080/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"email":"test@example.com","password":"password123","name":"Alice"}'

# Login
TOKEN=$(curl -s -X POST http://localhost:8080/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"email":"test@example.com","password":"password123"}' | jq -r '.token')

# Create order
curl -X POST http://localhost:8080/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{
    "items": [
      {"product_id":"prod-1","name":"Laptop","quantity":1,"unit_price":999.99},
      {"product_id":"prod-2","name":"Mouse","quantity":2,"unit_price":29.99}
    ]
  }'
```

---

## Key Concepts Demonstrated

### PostgreSQL
| File | Concepts |
|------|----------|
| `internal/database/postgres/connection.go` | pgxpool, connection pool tuning, `MaxConns`, `MaxConnLifetime` |
| `internal/database/postgres/repository.go` | Named queries, `$N` placeholders, `SendBatch` for bulk inserts, `pgx.ErrNoRows` |
| `internal/database/postgres/transactions.go` | `BEGIN/COMMIT/ROLLBACK`, `SERIALIZABLE` isolation, `SELECT FOR UPDATE` (pessimistic lock), Savepoints |
| `migrations/` | `CREATE INDEX`, partial indexes, composite indexes, FK constraints, check constraints, triggers |

### Redis
| File | Concepts |
|------|----------|
| `internal/database/redis/cache.go` | Cache-aside, write-through, TTL expiry, SETNX distributed lock, Lua script for atomic release, sliding-window rate limiter via sorted set, Pub/Sub, session store via Hash, leaderboard via sorted set |

### MongoDB
| File | Concepts |
|------|----------|
| `internal/database/mongo/connection.go` | Index types: single-field, compound, text, TTL; `EnsureIndexes` at startup |
| `internal/database/mongo/repository.go` | `bson.D` vs `bson.M`, projection, `$text` + `$meta:textScore`, Upsert with `$set`/`$setOnInsert`, Aggregation pipeline: `$match → $group → $sort → $limit → $project`, `$bucket` for histograms |

### Kafka
| File | Concepts |
|------|----------|
| `internal/broker/kafka/producer.go` | Partitioning by key (ordering guarantee), `RequiredAcks`, batching, compression (Snappy), async vs sync writes, message headers |
| `internal/broker/kafka/consumer.go` | Consumer groups (horizontal scaling), manual offset commit (at-least-once), exponential backoff retry, Dead Letter Queue (DLQ), `FetchMessage` vs `ReadMessage` |

### RabbitMQ
| File | Concepts |
|------|----------|
| `internal/broker/rabbitmq/connection.go` | Exchange types: Direct, Fanout, Topic, Dead Letter Exchange; QoS/prefetch for fair dispatch; queue TTL and max-length |
| `internal/broker/rabbitmq/producer.go` | Publishing to direct (routing key), fanout (broadcast), topic (pattern routing); `Persistent` vs `Transient` delivery mode |
| `internal/broker/rabbitmq/consumer.go` | Manual ack/nack, `x-death` header for retry counting, requeue vs DLQ routing |

### gRPC
| File | Concepts |
|------|----------|
| `proto/order.proto` | Unary + server-streaming RPC, `Timestamp`, field numbers |
| `internal/grpc/server/server.go` | `UnimplementedOrderServiceServer`, gRPC status codes, metadata (headers), `ChainUnaryInterceptor` (logging, auth, recovery), `ChainStreamInterceptor`, `KeepaliveParams`, reflection |
| `internal/grpc/client/client.go` | Client retry policy (JSON service config), deadline propagation (`WithTimeout`), client interceptors, `io.EOF` on stream close |

### REST API
| File | Concepts |
|------|----------|
| `internal/api/middleware/middleware.go` | JWT validation (HS256, `alg:none` attack prevention), sliding-window rate limit via Redis, `X-Request-ID` tracing, panic recovery, CORS |
| `internal/api/handlers/handlers.go` | Cache-aside in handlers, 201/409/422/404 status codes, `bcrypt` password comparison (constant-time), cache invalidation on write |
| `internal/api/router.go` | Chi route groups, per-group middleware stacks, admin-only routes |

---

## Infrastructure UIs
- **Kafka UI**: http://localhost:8090 — browse topics, messages, consumer groups
- **RabbitMQ Management**: http://localhost:15672 — queues, exchanges, bindings (guest/guest)

---

## Interview Cheat Sheet

**Q: When do you choose Kafka over RabbitMQ?**
> Kafka: high-throughput event streaming, replay/rewind, event sourcing, ordered per partition.
> RabbitMQ: complex routing, task queues, RPC patterns, lower throughput, message TTL.

**Q: What is a consumer group in Kafka?**
> A set of consumers that share a topic's partitions. Each partition goes to exactly one consumer in the group. Add consumers (up to partition count) to scale throughput horizontally.

**Q: What is cache-aside vs write-through?**
> Cache-aside: application reads cache; on miss, reads DB and populates cache.
> Write-through: every DB write also writes to cache (consistent, but doubles write latency).

**Q: What is SELECT FOR UPDATE?**
> Acquires a row-level lock so no other transaction can modify the row until the lock holder commits. Prevents lost updates in concurrent workflows.

**Q: What is a gRPC interceptor?**
> Middleware for gRPC — runs before/after every RPC. Used for auth, logging, rate limiting, recovery. Equivalent to HTTP middleware.

**Q: Difference between SERIALIZABLE and READ COMMITTED isolation?**
> READ COMMITTED (default): sees only committed data at statement time; allows phantom reads.
> SERIALIZABLE: transactions appear to run one at a time; prevents phantom reads and write skew. Higher cost (may abort with serialization failure — retry required).
