# dev.ps1 — Windows replacement for the Makefile
# Usage: .\dev.ps1 <command>
# Example: .\dev.ps1 infra-up

param([string]$Command = "help")

$MIGRATE_URL = "postgres://shopflow:shopflow@localhost:5432/shopflow?sslmode=disable"
$PB_OUT      = "internal/grpc/pb"

function Invoke-InfraUp {
    Write-Host "Starting Docker infrastructure..." -ForegroundColor Cyan
    docker compose up -d
    Write-Host ""
    Write-Host "Services ready:" -ForegroundColor Green
    Write-Host "  Kafka UI:    http://localhost:8090"
    Write-Host "  RabbitMQ:   http://localhost:15672  (guest/guest)"
    Write-Host "  Postgres:   localhost:5432"
    Write-Host "  Redis:      localhost:6379"
    Write-Host "  MongoDB:    localhost:27017"
}

function Invoke-InfraDown {
    docker compose down
}

function Invoke-InfraClean {
    Write-Warning "This will DELETE all data volumes!"
    $confirm = Read-Host "Type 'yes' to confirm"
    if ($confirm -eq "yes") { docker compose down -v }
}

function Invoke-MigrateUp {
    migrate -path migrations -database $MIGRATE_URL up
}

function Invoke-MigrateDown {
    migrate -path migrations -database $MIGRATE_URL down 1
}

function Invoke-Proto {
    New-Item -ItemType Directory -Force -Path $PB_OUT | Out-Null
    protoc `
        --go_out=$PB_OUT --go_opt=paths=source_relative `
        --go-grpc_out=$PB_OUT --go-grpc_opt=paths=source_relative `
        proto/*.proto
    Write-Host "Proto files generated in ./$PB_OUT" -ForegroundColor Green
}

function Invoke-Tidy {
    go mod tidy
}

function Invoke-Build {
    Invoke-Proto
    New-Item -ItemType Directory -Force -Path bin | Out-Null
    go build -o bin/api.exe           ./cmd/api
    go build -o bin/order-service.exe ./cmd/order-service
    go build -o bin/worker.exe        ./cmd/worker
    Write-Host "Binaries built in ./bin/" -ForegroundColor Green
}

function Invoke-RunApi {
    go run ./cmd/api
}

function Invoke-RunOrderService {
    go run ./cmd/order-service
}

function Invoke-RunWorker {
    go run ./cmd/worker
}

function Invoke-Test {
    go test -race -cover ./...
}

function Invoke-Vet {
    go vet ./...
}

function Show-Help {
    Write-Host ""
    Write-Host "ShopFlow dev script — Windows PowerShell" -ForegroundColor Cyan
    Write-Host ""
    Write-Host "Usage: .\dev.ps1 <command>" -ForegroundColor Yellow
    Write-Host ""
    Write-Host "Infrastructure:"
    Write-Host "  infra-up           Start all Docker services"
    Write-Host "  infra-down         Stop Docker services"
    Write-Host "  infra-clean        Stop + delete all data volumes"
    Write-Host ""
    Write-Host "Database:"
    Write-Host "  migrate-up         Apply all pending migrations"
    Write-Host "  migrate-down       Roll back last migration"
    Write-Host ""
    Write-Host "Code generation:"
    Write-Host "  proto              Generate gRPC code from .proto files"
    Write-Host "  tidy               Run go mod tidy"
    Write-Host ""
    Write-Host "Run services:"
    Write-Host "  run-api            Start REST API on :8080"
    Write-Host "  run-order-service  Start gRPC server on :50051"
    Write-Host "  run-worker         Start Kafka + RabbitMQ worker"
    Write-Host ""
    Write-Host "Build & test:"
    Write-Host "  build              Build all three binaries to ./bin/"
    Write-Host "  test               Run tests with race detector"
    Write-Host "  vet                Run go vet"
    Write-Host ""
}

switch ($Command) {
    "infra-up"           { Invoke-InfraUp }
    "infra-down"         { Invoke-InfraDown }
    "infra-clean"        { Invoke-InfraClean }
    "migrate-up"         { Invoke-MigrateUp }
    "migrate-down"       { Invoke-MigrateDown }
    "proto"              { Invoke-Proto }
    "tidy"               { Invoke-Tidy }
    "build"              { Invoke-Build }
    "run-api"            { Invoke-RunApi }
    "run-order-service"  { Invoke-RunOrderService }
    "run-worker"         { Invoke-RunWorker }
    "test"               { Invoke-Test }
    "vet"                { Invoke-Vet }
    "help"               { Show-Help }
    default {
        Write-Host "Unknown command: $Command" -ForegroundColor Red
        Show-Help
        exit 1
    }
}
