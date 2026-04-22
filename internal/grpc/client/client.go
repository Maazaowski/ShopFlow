// gRPC client — connection management, interceptors, and streaming.
//
// Interview concepts:
//   - Client-side load balancing: gRPC can resolve multiple backend addresses
//     and distribute calls across them (round-robin, etc.)
//   - Deadlines: always set a deadline on the client — the server enforces it too
//   - Retry policy: gRPC has built-in configurable retry (unlike HTTP clients)
//   - Connection backoff: automatic reconnection with exponential backoff
//   - Metadata: equivalent of HTTP headers — carry auth tokens, trace IDs
package client

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	pb "github.com/Maazaowski/ShopFlow/internal/grpc/pb"
)

// OrderClient wraps the generated gRPC stub with application-level helpers.
type OrderClient struct {
	conn   *grpc.ClientConn
	client pb.OrderServiceClient
	logger *zap.Logger
}

// Connect creates a gRPC client connection with retry policy and interceptors.
func Connect(addr string, logger *zap.Logger) (*OrderClient, error) {
	// Retry policy: automatically retry on transient failures.
	// Defined as JSON per gRPC service config specification.
	retryPolicy := `{
		"methodConfig": [{
			"name": [{"service": "order.OrderService"}],
			"retryPolicy": {
				"maxAttempts": 3,
				"initialBackoff": "0.1s",
				"maxBackoff": "1s",
				"backoffMultiplier": 2,
				"retryableStatusCodes": ["UNAVAILABLE", "RESOURCE_EXHAUSTED"]
			},
			"waitForReady": true,
			"timeout": "10s"
		}]
	}`

	conn, err := grpc.NewClient(addr,
		// In production replace with TLS credentials
		grpc.WithTransportCredentials(insecure.NewCredentials()),

		// Default service config (overridden by server if it provides one)
		grpc.WithDefaultServiceConfig(retryPolicy),

		// Client-side unary interceptor — adds auth token and trace ID
		grpc.WithChainUnaryInterceptor(
			clientLoggingInterceptor(logger),
			clientAuthInterceptor(),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("grpc dial %s: %w", addr, err)
	}

	return &OrderClient{
		conn:   conn,
		client: pb.NewOrderServiceClient(conn),
		logger: logger,
	}, nil
}

// Close tears down the connection.
func (c *OrderClient) Close() error {
	return c.conn.Close()
}

// ─── Unary calls ──────────────────────────────────────────────────────────────

// CreateOrder sends a create-order RPC with a deadline.
func (c *OrderClient) CreateOrder(ctx context.Context, userID string, items []*pb.OrderItem) (*pb.Order, error) {
	// Always set a deadline — without it the call can hang forever
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resp, err := c.client.CreateOrder(ctx, &pb.CreateOrderRequest{
		UserId: userID,
		Items:  items,
	})
	if err != nil {
		return nil, fmt.Errorf("CreateOrder RPC: %w", err)
	}
	return resp.Order, nil
}

// GetOrder fetches an order by ID.
func (c *OrderClient) GetOrder(ctx context.Context, orderID string) (*pb.Order, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	resp, err := c.client.GetOrder(ctx, &pb.GetOrderRequest{OrderId: orderID})
	if err != nil {
		return nil, fmt.Errorf("GetOrder RPC: %w", err)
	}
	return resp.Order, nil
}

// UpdateOrderStatus sends a status update RPC.
func (c *OrderClient) UpdateOrderStatus(ctx context.Context, orderID, newStatus string) (*pb.Order, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	resp, err := c.client.UpdateOrderStatus(ctx, &pb.UpdateOrderStatusRequest{
		OrderId: orderID,
		Status:  newStatus,
	})
	if err != nil {
		return nil, fmt.Errorf("UpdateOrderStatus RPC: %w", err)
	}
	return resp.Order, nil
}

// ─── Server streaming call ────────────────────────────────────────────────────

// WatchOrder subscribes to real-time status updates for an order.
// onUpdate is called for each status update received from the server.
// Blocks until the stream closes or ctx is cancelled.
func (c *OrderClient) WatchOrder(ctx context.Context, orderID string, onUpdate func(status string, updatedAt time.Time)) error {
	stream, err := c.client.WatchOrder(ctx, &pb.WatchOrderRequest{OrderId: orderID})
	if err != nil {
		return fmt.Errorf("WatchOrder RPC: %w", err)
	}

	c.logger.Info("grpc: watching order", zap.String("order_id", orderID))

	for {
		update, err := stream.Recv()
		if err == io.EOF {
			// Server closed the stream (order reached terminal state)
			c.logger.Info("grpc: watch stream closed by server")
			return nil
		}
		if err != nil {
			return fmt.Errorf("recv: %w", err)
		}
		onUpdate(update.Status, update.UpdatedAt.AsTime())
	}
}

// ─── Client interceptors ──────────────────────────────────────────────────────

func clientLoggingInterceptor(logger *zap.Logger) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		logger.Debug("grpc client: call",
			zap.String("method", method),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err),
		)
		return err
	}
}

// clientAuthInterceptor injects the auth token from context into gRPC metadata.
func clientAuthInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		// In production: read token from context (set by auth middleware)
		token, _ := ctx.Value("auth_token").(string)
		if token != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// ─── Helper: pretty-print a proto message for debugging ──────────────────────

func PrettyPrint(v any) string {
	b, _ := json.MarshalIndent(v, "", "  ")
	return string(b)
}
