// Package api wires up the HTTP router.
//
// Chi router — lightweight, idiomatic Go, uses the stdlib http.Handler interface.
// Routes are grouped by resource; middleware stacks are applied per group.
package api

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/Maazaowski/ShopFlow/internal/api/handlers"
	"github.com/Maazaowski/ShopFlow/internal/api/middleware"
	"github.com/Maazaowski/ShopFlow/internal/database/redis"
	"go.uber.org/zap"
)

// NewRouter builds and returns the Chi router with all routes and middleware.
func NewRouter(deps *handlers.Deps, cache *redis.Client, logger *zap.Logger, jwtSecret string) http.Handler {
	r := chi.NewRouter()

	// ── Global middleware (applied to every request) ──────────────────────────
	r.Use(middleware.Recovery(logger))
	r.Use(middleware.RequestID)
	r.Use(middleware.Logger(logger))
	r.Use(middleware.CORS("http://localhost:3000"))
	r.Use(chimiddleware.Compress(5)) // gzip responses
	r.Use(chimiddleware.Timeout(30 * time.Second))

	// ── Public routes (no auth required) ─────────────────────────────────────
	r.Group(func(r chi.Router) {
		// Global rate limit: 100 req/min per IP — protects the login endpoint
		r.Use(middleware.RateLimit(cache, 100, time.Minute))

		r.Post("/auth/register", handlers.Register(deps))
		r.Post("/auth/login", handlers.Login(deps))

		// Product browsing is public
		r.Get("/products", handlers.ListProducts(deps))
		r.Get("/products/search", handlers.SearchProducts(deps))
		r.Get("/products/stats", handlers.GetCategoryStats(deps))
	})

	// ── Authenticated routes ──────────────────────────────────────────────────
	r.Group(func(r chi.Router) {
		r.Use(middleware.Auth(jwtSecret))
		// Tighter rate limit for authenticated API calls
		r.Use(middleware.RateLimit(cache, 300, time.Minute))

		// Orders
		r.Post("/orders", handlers.CreateOrder(deps))
		r.Get("/orders", handlers.ListMyOrders(deps))
		r.Get("/orders/{orderID}", handlers.GetOrder(deps))
	})

	// ── Admin-only routes ─────────────────────────────────────────────────────
	r.Group(func(r chi.Router) {
		r.Use(middleware.Auth(jwtSecret))
		r.Use(middleware.AdminOnly)

		r.Patch("/orders/{orderID}/status", handlers.UpdateOrderStatus(deps))
	})

	// ── Health check ──────────────────────────────────────────────────────────
	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	return r
}
