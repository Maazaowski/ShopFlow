// cmd/order-service — gRPC Order Service entrypoint.
//
// Runs the internal gRPC server that other services call directly.
// Separate from the REST API so internal traffic bypasses the public gateway.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"go.uber.org/zap"

	"github.com/Maazaowski/ShopFlow/config"
	"github.com/Maazaowski/ShopFlow/internal/database/postgres"
	grpcserver "github.com/Maazaowski/ShopFlow/internal/grpc/server"
)

func main() {
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	cfg, err := config.Load()
	if err != nil {
		logger.Fatal("load config", zap.Error(err))
	}

	ctx := context.Background()

	db, err := postgres.Connect(ctx, cfg.Postgres)
	if err != nil {
		logger.Fatal("postgres connect", zap.Error(err))
	}
	defer db.Close()

	orderRepo := postgres.NewOrderRepository(db)
	orderServer := grpcserver.NewOrderServer(orderRepo, logger)
	srv := grpcserver.NewGRPCServer(orderServer, logger)

	addr := ":" + cfg.GRPC.Port
	logger.Info("grpc server starting", zap.String("addr", addr))

	// Run gRPC server in background
	errCh := make(chan error, 1)
	go func() {
		errCh <- grpcserver.Listen(srv, addr)
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		logger.Fatal("grpc server error", zap.Error(err))
	case sig := <-quit:
		logger.Info("shutdown signal received", zap.String("signal", sig.String()))
	}

	// GracefulStop waits for in-flight RPCs to finish
	srv.GracefulStop()
	logger.Info("grpc server stopped")
}
