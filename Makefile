# ShopFlow Makefile
# Usage: make <target>

BINARY_DIR   := bin
PROTO_DIR    := proto
PB_OUT       := internal/grpc/pb
MIGRATE_URL  := postgres://shopflow:shopflow@localhost:5432/shopflow?sslmode=disable

.PHONY: all build run-api run-order-service run-worker \
        proto migrate-up migrate-down migrate-create \
        infra-up infra-down \
        tidy vet lint test help

## ── Build ────────────────────────────────────────────────────────────────────

all: build

build: proto
	@if not exist $(BINARY_DIR) mkdir $(BINARY_DIR)
	go build -o $(BINARY_DIR)/api.exe           ./cmd/api
	go build -o $(BINARY_DIR)/order-service.exe ./cmd/order-service
	go build -o $(BINARY_DIR)/worker.exe        ./cmd/worker
	@echo "Binaries built in ./$(BINARY_DIR)"

## ── Run ──────────────────────────────────────────────────────────────────────

run-api:
	go run ./cmd/api

run-order-service:
	go run ./cmd/order-service

run-worker:
	go run ./cmd/worker

## ── Proto code generation ────────────────────────────────────────────────────
# Requires: protoc, protoc-gen-go, protoc-gen-go-grpc
# Install: go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
#          go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

proto:
	@if not exist $(PB_OUT) mkdir $(PB_OUT)
	protoc -I $(PROTO_DIR) --go_out=$(PB_OUT) --go_opt=paths=source_relative --go-grpc_out=$(PB_OUT) --go-grpc_opt=paths=source_relative order.proto
	@echo "Proto files generated in ./$(PB_OUT)"

## ── Database migrations (golang-migrate) ─────────────────────────────────────
# Install: go install -tags 'postgres' github.com/golang-migrate/migrate/v4/cmd/migrate@latest

migrate-up:
	migrate -path migrations -database "$(MIGRATE_URL)" up

migrate-down:
	migrate -path migrations -database "$(MIGRATE_URL)" down 1

migrate-create:
	@set /p name="Migration name: " && migrate create -ext sql -dir migrations -seq %name%

## ── Infrastructure ───────────────────────────────────────────────────────────

infra-up:
	docker compose up -d
	@echo "Infrastructure ready."
	@echo "  Kafka UI:   http://localhost:8090"
	@echo "  RabbitMQ:   http://localhost:15672 (guest/guest)"
	@echo "  Postgres:   localhost:5432"
	@echo "  Redis:      localhost:6379"
	@echo "  MongoDB:    localhost:27017"

infra-down:
	docker compose down

infra-clean:  ## also removes volumes (deletes all data!)
	docker compose down -v

## ── Code quality ─────────────────────────────────────────────────────────────

tidy:
	go mod tidy

vet:
	go vet ./...

lint:
	golangci-lint run ./...

test:
	go test -race -cover ./...

## ── Help ─────────────────────────────────────────────────────────────────────

help:
	@echo "Available targets:"
	@echo "  make infra-up          Start all Docker services"
	@echo "  make migrate-up        Run database migrations"
	@echo "  make proto             Generate gRPC code from .proto files"
	@echo "  make run-api           Start the REST API server (port 8080)"
	@echo "  make run-order-service Start the gRPC order service (port 50051)"
	@echo "  make run-worker        Start the Kafka+RabbitMQ worker"
	@echo "  make build             Build all three binaries"
	@echo "  make test              Run tests with race detector"
