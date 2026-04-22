// Package server implements the gRPC OrderService server.
//
// Interview concepts:
//   - Interceptors (middleware for gRPC): logging, auth, recovery, rate limiting
//   - Server streaming: push updates to client without polling
//   - gRPC status codes (codes.NotFound, codes.Internal, etc.) ≈ HTTP status codes
//   - Context deadline propagation: client timeout bubbles into server handlers
//   - Reflection: allows tools like grpcurl/Postman to discover your API
package server

import (
	"context"
	"fmt"
	"net"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/google/uuid"
	"github.com/Maazaowski/ShopFlow/internal/database/postgres"
	"github.com/Maazaowski/ShopFlow/internal/domain"
	pb "github.com/Maazaowski/ShopFlow/internal/grpc/pb"
)

// OrderServer implements the pb.OrderServiceServer interface.
type OrderServer struct {
	pb.UnimplementedOrderServiceServer // embed for forward compatibility
	orderRepo *postgres.OrderRepository
	logger    *zap.Logger
	// subscribers receives live status updates per order (for WatchOrder)
	subscribers map[string][]chan domain.OrderStatus
}

func NewOrderServer(repo *postgres.OrderRepository, logger *zap.Logger) *OrderServer {
	return &OrderServer{
		orderRepo:   repo,
		logger:      logger,
		subscribers: make(map[string][]chan domain.OrderStatus),
	}
}

// ─── Unary RPCs ───────────────────────────────────────────────────────────────

func (s *OrderServer) CreateOrder(ctx context.Context, req *pb.CreateOrderRequest) (*pb.CreateOrderResponse, error) {
	// Extract metadata (gRPC equivalent of HTTP headers)
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if requestID := md.Get("x-request-id"); len(requestID) > 0 {
			s.logger.Debug("grpc: create order", zap.String("request_id", requestID[0]))
		}
	}

	userID, err := uuid.Parse(req.UserId)
	if err != nil {
		// Always return gRPC status errors — raw Go errors become codes.Internal
		return nil, status.Errorf(codes.InvalidArgument, "invalid user_id: %v", err)
	}

	if len(req.Items) == 0 {
		return nil, status.Error(codes.InvalidArgument, "order must have at least one item")
	}

	items := make([]domain.OrderItem, len(req.Items))
	total := 0.0
	for i, item := range req.Items {
		items[i] = domain.OrderItem{
			ProductID: item.ProductId,
			Name:      item.Name,
			Quantity:  int(item.Quantity),
			UnitPrice: item.UnitPrice,
		}
		total += item.UnitPrice * float64(item.Quantity)
	}

	order := &domain.Order{
		ID:         uuid.New(),
		UserID:     userID,
		Items:      items,
		Status:     domain.OrderStatusPending,
		TotalPrice: total,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}

	if err := s.orderRepo.Create(ctx, order); err != nil {
		s.logger.Error("grpc: create order failed", zap.Error(err))
		return nil, status.Errorf(codes.Internal, "create order: %v", err)
	}

	return &pb.CreateOrderResponse{Order: domainOrderToProto(order)}, nil
}

func (s *OrderServer) GetOrder(ctx context.Context, req *pb.GetOrderRequest) (*pb.GetOrderResponse, error) {
	id, err := uuid.Parse(req.OrderId)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid order_id: %v", err)
	}

	order, err := s.orderRepo.GetByID(ctx, id)
	if err != nil {
		if err == postgres.ErrNotFound {
			return nil, status.Errorf(codes.NotFound, "order %s not found", req.OrderId)
		}
		return nil, status.Errorf(codes.Internal, "get order: %v", err)
	}

	return &pb.GetOrderResponse{Order: domainOrderToProto(order)}, nil
}

func (s *OrderServer) UpdateOrderStatus(ctx context.Context, req *pb.UpdateOrderStatusRequest) (*pb.UpdateOrderStatusResponse, error) {
	id, err := uuid.Parse(req.OrderId)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "invalid order_id: %v", err)
	}

	newStatus := domain.OrderStatus(req.Status)
	if err := s.orderRepo.UpdateStatus(ctx, id, newStatus); err != nil {
		if err == postgres.ErrNotFound {
			return nil, status.Errorf(codes.NotFound, "order %s not found", req.OrderId)
		}
		return nil, status.Errorf(codes.Internal, "update status: %v", err)
	}

	// Notify any watchers of the status change
	s.notifyWatchers(req.OrderId, newStatus)

	order, _ := s.orderRepo.GetByID(ctx, id)
	return &pb.UpdateOrderStatusResponse{Order: domainOrderToProto(order)}, nil
}

// ─── Server Streaming RPC ─────────────────────────────────────────────────────

// WatchOrder demonstrates server-side streaming.
// The client calls this once and receives a stream of status updates.
// The server keeps the stream open until the order is delivered/cancelled
// or the client disconnects.
func (s *OrderServer) WatchOrder(req *pb.WatchOrderRequest, stream pb.OrderService_WatchOrderServer) error {
	s.logger.Info("grpc: client watching order", zap.String("order_id", req.OrderId))

	// Register a channel for this order
	ch := make(chan domain.OrderStatus, 10)
	s.subscribers[req.OrderId] = append(s.subscribers[req.OrderId], ch)
	defer s.removeSubscriber(req.OrderId, ch)

	// Terminal statuses — close stream when reached
	terminal := map[domain.OrderStatus]bool{
		domain.OrderStatusDelivered:  true,
		domain.OrderStatusCancelled:  true,
	}

	for {
		select {
		case <-stream.Context().Done():
			// Client disconnected
			s.logger.Info("grpc: watch client disconnected", zap.String("order_id", req.OrderId))
			return nil

		case newStatus, ok := <-ch:
			if !ok {
				return nil
			}
			update := &pb.OrderStatusUpdate{
				OrderId:   req.OrderId,
				Status:    string(newStatus),
				UpdatedAt: timestamppb.Now(),
			}
			if err := stream.Send(update); err != nil {
				return fmt.Errorf("send update: %w", err)
			}
			if terminal[newStatus] {
				return nil // close the stream naturally
			}
		}
	}
}

func (s *OrderServer) notifyWatchers(orderID string, status domain.OrderStatus) {
	for _, ch := range s.subscribers[orderID] {
		select {
		case ch <- status:
		default: // don't block if subscriber is slow
		}
	}
}

func (s *OrderServer) removeSubscriber(orderID string, target chan domain.OrderStatus) {
	subs := s.subscribers[orderID]
	for i, ch := range subs {
		if ch == target {
			s.subscribers[orderID] = append(subs[:i], subs[i+1:]...)
			close(target)
			return
		}
	}
}

// ─── gRPC Server Setup ───────────────────────────────────────────────────────

// NewGRPCServer builds the gRPC server with interceptors and options.
func NewGRPCServer(orderServer *OrderServer, logger *zap.Logger) *grpc.Server {
	srv := grpc.NewServer(
		// Unary interceptor chain (executed in order)
		grpc.ChainUnaryInterceptor(
			unaryLoggingInterceptor(logger),
			unaryAuthInterceptor(),
			unaryRecoveryInterceptor(logger),
		),
		// Stream interceptor for streaming RPCs
		grpc.ChainStreamInterceptor(
			streamLoggingInterceptor(logger),
		),
		// Keep-alive: ping idle clients to detect dead connections
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle: 15 * time.Second,
			Time:              5 * time.Second,
			Timeout:           1 * time.Second,
		}),
		grpc.MaxRecvMsgSize(10 * 1024 * 1024), // 10 MB max message
	)

	pb.RegisterOrderServiceServer(srv, orderServer)

	// Reflection allows grpcurl, Postman, etc. to discover your API
	reflection.Register(srv)

	return srv
}

// Listen starts the gRPC server on the given address.
func Listen(srv *grpc.Server, addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("grpc listen: %w", err)
	}
	return srv.Serve(lis)
}

// ─── Interceptors ─────────────────────────────────────────────────────────────

// unaryLoggingInterceptor logs every unary RPC call with duration.
func unaryLoggingInterceptor(logger *zap.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		logger.Info("grpc: unary call",
			zap.String("method", info.FullMethod),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err),
		)
		return resp, err
	}
}

// unaryAuthInterceptor validates the "authorization" metadata header.
// Skips unauthenticated methods (CreateOrder is open for demo purposes).
func unaryAuthInterceptor() grpc.UnaryServerInterceptor {
	open := map[string]bool{
		"/order.OrderService/GetOrder": true, // demo: open endpoint
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if open[info.FullMethod] {
			return handler(ctx, req)
		}
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}
		tokens := md.Get("authorization")
		if len(tokens) == 0 || tokens[0] == "" {
			return nil, status.Error(codes.Unauthenticated, "missing authorization token")
		}
		// In production: validate JWT here
		return handler(ctx, req)
	}
}

// unaryRecoveryInterceptor catches panics and converts them to gRPC errors.
func unaryRecoveryInterceptor(logger *zap.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("grpc: panic recovered",
					zap.String("method", info.FullMethod),
					zap.Any("panic", r),
				)
				err = status.Errorf(codes.Internal, "internal server error")
			}
		}()
		return handler(ctx, req)
	}
}

func streamLoggingInterceptor(logger *zap.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, ss)
		logger.Info("grpc: stream call",
			zap.String("method", info.FullMethod),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err),
		)
		return err
	}
}

// ─── Proto conversion helpers ─────────────────────────────────────────────────

func domainOrderToProto(o *domain.Order) *pb.Order {
	items := make([]*pb.OrderItem, len(o.Items))
	for i, item := range o.Items {
		items[i] = &pb.OrderItem{
			ProductId: item.ProductID,
			Name:      item.Name,
			Quantity:  int32(item.Quantity),
			UnitPrice: item.UnitPrice,
		}
	}
	return &pb.Order{
		Id:         o.ID.String(),
		UserId:     o.UserID.String(),
		Items:      items,
		Status:     string(o.Status),
		TotalPrice: o.TotalPrice,
		CreatedAt:  timestamppb.New(o.CreatedAt),
		UpdatedAt:  timestamppb.New(o.UpdatedAt),
	}
}
