// cmd/api — REST API gateway entrypoint.
//
// Startup sequence:
//   1. Load config
//   2. Connect to all data stores (Postgres, Redis, MongoDB)
//   3. Connect to message brokers (Kafka, RabbitMQ)
//   4. Build dependency graph
//   5. Start HTTP server
//   6. Block until SIGTERM/SIGINT → graceful shutdown
//
// Graceful shutdown gives in-flight requests time to complete before the
// process exits. Critical in Kubernetes / load-balanced environments.
package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/Maazaowski/ShopFlow/config"
	"github.com/Maazaowski/ShopFlow/internal/api"
	"github.com/Maazaowski/ShopFlow/internal/api/handlers"
	"github.com/Maazaowski/ShopFlow/internal/broker/kafka"
	"github.com/Maazaowski/ShopFlow/internal/broker/rabbitmq"
	mongoRepo "github.com/Maazaowski/ShopFlow/internal/database/mongo"
	"github.com/Maazaowski/ShopFlow/internal/database/postgres"
	redisClient "github.com/Maazaowski/ShopFlow/internal/database/redis"
)

func main() {
	// ── Logger ────────────────────────────────────────────────────────────────
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	// ── Config ────────────────────────────────────────────────────────────────
	cfg, err := config.Load()
	if err != nil {
		logger.Fatal("load config", zap.Error(err))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// ── Postgres ─────────────────────────────────────────────────────────────
	db, err := postgres.Connect(ctx, cfg.Postgres)
	if err != nil {
		logger.Fatal("postgres connect", zap.Error(err))
	}
	defer db.Close()
	logger.Info("postgres connected")

	// ── Redis ─────────────────────────────────────────────────────────────────
	cache, err := redisClient.Connect(ctx, cfg.Redis)
	if err != nil {
		logger.Fatal("redis connect", zap.Error(err))
	}
	defer cache.Close()
	logger.Info("redis connected")

	// ── MongoDB ───────────────────────────────────────────────────────────────
	mongoClient, err := mongoRepo.Connect(ctx, cfg.Mongo)
	if err != nil {
		logger.Fatal("mongo connect", zap.Error(err))
	}
	defer mongoClient.Disconnect(ctx)
	// Ensure indexes exist at startup
	if err := mongoClient.EnsureIndexes(ctx); err != nil {
		logger.Warn("mongo ensure indexes", zap.Error(err))
	}
	logger.Info("mongodb connected")

	// ── Kafka Producer ────────────────────────────────────────────────────────
	kafkaProducer := kafka.NewProducer(cfg.Kafka, logger)
	defer kafkaProducer.Close()
	logger.Info("kafka producer ready")

	// ── RabbitMQ ──────────────────────────────────────────────────────────────
	rabbitConn, err := rabbitmq.Connect(cfg.RabbitMQ, logger)
	if err != nil {
		logger.Fatal("rabbitmq connect", zap.Error(err))
	}
	defer rabbitConn.Close()
	rabbitPub := rabbitmq.NewPublisher(rabbitConn, logger)
	logger.Info("rabbitmq connected")

	// ── Dependency graph ──────────────────────────────────────────────────────
	deps := &handlers.Deps{
		UserRepo:    postgres.NewUserRepository(db),
		OrderRepo:   postgres.NewOrderRepository(db),
		ProductRepo: mongoRepo.NewProductRepository(mongoClient),
		Cache:       cache,
		KafkaProd:   kafkaProducer,
		RabbitPub:   rabbitPub,
		Logger:      logger,
		JWTSecret:   cfg.JWT.Secret,
		JWTExpiry:   cfg.JWT.ExpiryHours,
	}

	// ── HTTP Server ───────────────────────────────────────────────────────────
	router := api.NewRouter(deps, cache, logger, cfg.JWT.Secret)
	srv := &http.Server{
		Addr:         ":" + cfg.Server.Port,
		Handler:      router,
		ReadTimeout:  time.Duration(cfg.Server.ReadTimeout) * time.Second,
		WriteTimeout: time.Duration(cfg.Server.WriteTimeout) * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Start server in goroutine so we can listen for shutdown signal
	serverErr := make(chan error, 1)
	go func() {
		logger.Info("http server starting", zap.String("addr", srv.Addr))
		serverErr <- srv.ListenAndServe()
	}()

	// ── Graceful shutdown ─────────────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-serverErr:
		logger.Fatal("http server error", zap.Error(err))
	case sig := <-quit:
		logger.Info("shutdown signal received", zap.String("signal", sig.String()))
	}

	// Give in-flight requests 15 seconds to complete
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown error", zap.Error(err))
	}
	logger.Info("server stopped gracefully")
}
