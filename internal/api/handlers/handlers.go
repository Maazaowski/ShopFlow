// Package handlers implements the HTTP handler functions for ShopFlow's REST API.
//
// REST design concepts demonstrated:
//   - Resource-oriented URLs: /orders/{id}, not /getOrder?id=...
//   - HTTP method semantics: GET (read), POST (create), PATCH (partial update)
//   - Proper status codes: 201 Created, 404 Not Found, 409 Conflict, 422 Unprocessable
//   - Consistent JSON envelope: always return {"data": ...} or {"error": ...}
//   - Cache-aside: check Redis first, populate on miss, invalidate on write
package handlers

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/Maazaowski/ShopFlow/internal/api/middleware"
	"github.com/Maazaowski/ShopFlow/internal/broker/kafka"
	"github.com/Maazaowski/ShopFlow/internal/broker/rabbitmq"
	"github.com/Maazaowski/ShopFlow/internal/database/mongo"
	"github.com/Maazaowski/ShopFlow/internal/database/postgres"
	"github.com/Maazaowski/ShopFlow/internal/database/redis"
	"github.com/Maazaowski/ShopFlow/internal/domain"
	"go.uber.org/zap"
	"golang.org/x/crypto/bcrypt"
)

// ─── Dependencies container ───────────────────────────────────────────────────

type Deps struct {
	UserRepo    *postgres.UserRepository
	OrderRepo   *postgres.OrderRepository
	ProductRepo *mongo.ProductRepository
	Cache       *redis.Client
	KafkaProd   *kafka.Producer
	RabbitPub   *rabbitmq.Publisher
	Logger      *zap.Logger
	JWTSecret   string
	JWTExpiry   int
}

// ─── Auth handlers ────────────────────────────────────────────────────────────

// Register handles POST /auth/register
func Register(deps *Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req domain.RegisterRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid request body")
			return
		}
		if req.Email == "" || req.Password == "" || req.Name == "" {
			writeError(w, http.StatusUnprocessableEntity, "email, password, and name are required")
			return
		}
		if len(req.Password) < 8 {
			writeError(w, http.StatusUnprocessableEntity, "password must be at least 8 characters")
			return
		}

		user, err := deps.UserRepo.Create(r.Context(), req)
		if err != nil {
			if errors.Is(err, postgres.ErrDuplicate) {
				writeError(w, http.StatusConflict, "email already registered")
				return
			}
			deps.Logger.Error("register: create user", zap.Error(err))
			writeError(w, http.StatusInternalServerError, "could not create user")
			return
		}

		token, err := middleware.GenerateToken(user.ID.String(), string(user.Role), deps.JWTSecret, deps.JWTExpiry)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not generate token")
			return
		}

		writeJSON(w, http.StatusCreated, domain.LoginResponse{Token: token, User: *user})
	}
}

// Login handles POST /auth/login
func Login(deps *Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req domain.LoginRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid request body")
			return
		}

		user, err := deps.UserRepo.GetByEmail(r.Context(), req.Email)
		if err != nil {
			// Return 401 (not 404) so we don't leak whether the email exists
			writeError(w, http.StatusUnauthorized, "invalid credentials")
			return
		}

		if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(req.Password)); err != nil {
			writeError(w, http.StatusUnauthorized, "invalid credentials")
			return
		}

		token, err := middleware.GenerateToken(user.ID.String(), string(user.Role), deps.JWTSecret, deps.JWTExpiry)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not generate token")
			return
		}

		writeJSON(w, http.StatusOK, domain.LoginResponse{Token: token, User: *user})
	}
}

// ─── Order handlers ───────────────────────────────────────────────────────────

// CreateOrder handles POST /orders
func CreateOrder(deps *Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		userIDStr, _ := r.Context().Value(middleware.UserIDKey).(string)
		userID, err := uuid.Parse(userIDStr)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "invalid user id in token")
			return
		}

		var req domain.CreateOrderRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid request body")
			return
		}
		if len(req.Items) == 0 {
			writeError(w, http.StatusUnprocessableEntity, "order must contain at least one item")
			return
		}

		// Calculate total price
		total := 0.0
		for _, item := range req.Items {
			total += item.UnitPrice * float64(item.Quantity)
		}

		order := &domain.Order{
			ID:         uuid.New(),
			UserID:     userID,
			Items:      req.Items,
			Status:     domain.OrderStatusPending,
			TotalPrice: total,
			CreatedAt:  time.Now().UTC(),
			UpdatedAt:  time.Now().UTC(),
		}

		if err := deps.OrderRepo.Create(r.Context(), order); err != nil {
			deps.Logger.Error("create order: db", zap.Error(err))
			writeError(w, http.StatusInternalServerError, "could not create order")
			return
		}

		// Publish to Kafka for downstream processing (async — don't block response)
		event := domain.OrderEvent{
			EventID:   uuid.New().String(),
			EventType: "order.created",
			Order:     *order,
			Timestamp: time.Now(),
		}
		if err := deps.KafkaProd.PublishOrderEvent(r.Context(), event); err != nil {
			// Log but don't fail — the order is saved; Kafka can be retried
			deps.Logger.Warn("create order: kafka publish failed", zap.Error(err))
		}

		// Invalidate this user's cached order list
		_ = deps.Cache.InvalidatePattern(r.Context(), fmt.Sprintf("orders:user:%s:*", userID))

		// Update order count in Redis sorted set (for leaderboard)
		_ = deps.Cache.IncrOrderCount(r.Context(), userID.String())

		writeJSON(w, http.StatusCreated, order)
	}
}

// GetOrder handles GET /orders/{orderID}
// Demonstrates cache-aside pattern: Redis → Postgres fallback
func GetOrder(deps *Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		orderID := chi.URLParam(r, "orderID")
		id, err := uuid.Parse(orderID)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid order id")
			return
		}

		cacheKey := "order:" + orderID

		// 1. Check cache
		var order domain.Order
		if err := deps.Cache.Get(r.Context(), cacheKey, &order); err == nil {
			w.Header().Set("X-Cache", "HIT")
			writeJSON(w, http.StatusOK, order)
			return
		}

		// 2. Cache miss — query Postgres
		w.Header().Set("X-Cache", "MISS")
		dbOrder, err := deps.OrderRepo.GetByID(r.Context(), id)
		if err != nil {
			if errors.Is(err, postgres.ErrNotFound) {
				writeError(w, http.StatusNotFound, "order not found")
				return
			}
			writeError(w, http.StatusInternalServerError, "could not fetch order")
			return
		}

		// 3. Populate cache for next request (write-through on read miss)
		_ = deps.Cache.Set(r.Context(), cacheKey, dbOrder, 5*time.Minute)

		writeJSON(w, http.StatusOK, dbOrder)
	}
}

// ListMyOrders handles GET /orders?limit=20&offset=0
func ListMyOrders(deps *Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		userIDStr, _ := r.Context().Value(middleware.UserIDKey).(string)
		userID, _ := uuid.Parse(userIDStr)

		limit := queryInt(r, "limit", 20)
		offset := queryInt(r, "offset", 0)

		// Cap limit to prevent huge responses
		if limit > 100 {
			limit = 100
		}

		cacheKey := fmt.Sprintf("orders:user:%s:%d:%d", userID, limit, offset)

		var orders []domain.Order
		if err := deps.Cache.Get(r.Context(), cacheKey, &orders); err == nil {
			w.Header().Set("X-Cache", "HIT")
			writeJSON(w, http.StatusOK, orders)
			return
		}

		orders, err := deps.OrderRepo.ListByUser(r.Context(), userID, limit, offset)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not list orders")
			return
		}

		_ = deps.Cache.Set(r.Context(), cacheKey, orders, 2*time.Minute)
		writeJSON(w, http.StatusOK, orders)
	}
}

// UpdateOrderStatus handles PATCH /orders/{orderID}/status (admin only)
func UpdateOrderStatus(deps *Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		orderID := chi.URLParam(r, "orderID")
		id, err := uuid.Parse(orderID)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid order id")
			return
		}

		var body struct {
			Status string `json:"status"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeError(w, http.StatusBadRequest, "invalid request body")
			return
		}

		newStatus := domain.OrderStatus(body.Status)
		if err := deps.OrderRepo.UpdateStatus(r.Context(), id, newStatus); err != nil {
			if errors.Is(err, postgres.ErrNotFound) {
				writeError(w, http.StatusNotFound, "order not found")
				return
			}
			writeError(w, http.StatusInternalServerError, "could not update order")
			return
		}

		// Invalidate cached order
		_ = deps.Cache.Delete(r.Context(), "order:"+orderID)

		// Publish status change event to RabbitMQ (topic exchange)
		event := domain.OrderEvent{
			EventID:   uuid.New().String(),
			EventType: fmt.Sprintf("order.%s", body.Status),
			Timestamp: time.Now(),
		}
		_ = deps.RabbitPub.PublishEvent(r.Context(), event.EventType, event)

		writeJSON(w, http.StatusOK, map[string]string{"status": body.Status, "order_id": orderID})
	}
}

// ─── Product handlers ─────────────────────────────────────────────────────────

// ListProducts handles GET /products?category=electronics&limit=20
func ListProducts(deps *Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		category := r.URL.Query().Get("category")
		limit := int64(queryInt(r, "limit", 20))
		skip := int64(queryInt(r, "offset", 0))

		cacheKey := fmt.Sprintf("products:%s:%d:%d", category, limit, skip)

		var products []domain.Product
		if err := deps.Cache.Get(r.Context(), cacheKey, &products); err == nil {
			w.Header().Set("X-Cache", "HIT")
			writeJSON(w, http.StatusOK, products)
			return
		}

		products, err := deps.ProductRepo.ListByCategory(r.Context(), category, limit, skip)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not list products")
			return
		}

		_ = deps.Cache.Set(r.Context(), cacheKey, products, 10*time.Minute)
		writeJSON(w, http.StatusOK, products)
	}
}

// SearchProducts handles GET /products/search?q=laptop
func SearchProducts(deps *Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		if q == "" {
			writeError(w, http.StatusBadRequest, "query parameter 'q' is required")
			return
		}
		products, err := deps.ProductRepo.Search(r.Context(), q)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "search failed")
			return
		}
		writeJSON(w, http.StatusOK, products)
	}
}

// GetCategoryStats handles GET /products/stats — MongoDB aggregation
func GetCategoryStats(deps *Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		stats, err := deps.ProductRepo.CategoryStats(r.Context())
		if err != nil {
			writeError(w, http.StatusInternalServerError, "aggregation failed")
			return
		}
		writeJSON(w, http.StatusOK, stats)
	}
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func queryInt(r *http.Request, key string, defaultVal int) int {
	s := r.URL.Query().Get(key)
	if s == "" {
		return defaultVal
	}
	v, err := strconv.Atoi(s)
	if err != nil || v < 0 {
		return defaultVal
	}
	return v
}
