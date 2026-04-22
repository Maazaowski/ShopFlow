// Package postgres — Order & User repositories.
//
// Interview concepts:
//   - Repository pattern separates domain logic from SQL details
//   - Named queries with $N placeholders (pgx style, not "?" like database/sql)
//   - Scanning rows into structs manually — helps you understand what ORMs hide
//   - Context propagation for cancellation / timeouts
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/Maazaowski/ShopFlow/internal/domain"
	"golang.org/x/crypto/bcrypt"
)

// ─── Sentinel errors ─────────────────────────────────────────────────────────

var (
	ErrNotFound      = errors.New("record not found")
	ErrDuplicate     = errors.New("duplicate record")
	ErrInvalidInput  = errors.New("invalid input")
)

// ─── UserRepository ──────────────────────────────────────────────────────────

type UserRepository struct {
	db *DB
}

func NewUserRepository(db *DB) *UserRepository {
	return &UserRepository{db: db}
}

func (r *UserRepository) Create(ctx context.Context, req domain.RegisterRequest) (*domain.User, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}

	user := &domain.User{
		ID:           uuid.New(),
		Email:        req.Email,
		PasswordHash: string(hash),
		Name:         req.Name,
		Role:         domain.RoleCustomer,
		CreatedAt:    time.Now().UTC(),
		UpdatedAt:    time.Now().UTC(),
	}

	query := `
		INSERT INTO users (id, email, password_hash, name, role, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`
	_, err = r.db.Pool.Exec(ctx, query,
		user.ID, user.Email, user.PasswordHash, user.Name, user.Role,
		user.CreatedAt, user.UpdatedAt,
	)
	if err != nil {
		// pgx error code 23505 = unique_violation
		if isUniqueViolation(err) {
			return nil, ErrDuplicate
		}
		return nil, fmt.Errorf("insert user: %w", err)
	}
	return user, nil
}

func (r *UserRepository) GetByEmail(ctx context.Context, email string) (*domain.User, error) {
	query := `
		SELECT id, email, password_hash, name, role, created_at, updated_at
		FROM users WHERE email = $1
	`
	row := r.db.Pool.QueryRow(ctx, query, email)

	var u domain.User
	err := row.Scan(&u.ID, &u.Email, &u.PasswordHash, &u.Name, &u.Role, &u.CreatedAt, &u.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get user by email: %w", err)
	}
	return &u, nil
}

func (r *UserRepository) GetByID(ctx context.Context, id uuid.UUID) (*domain.User, error) {
	query := `
		SELECT id, email, password_hash, name, role, created_at, updated_at
		FROM users WHERE id = $1
	`
	row := r.db.Pool.QueryRow(ctx, query, id)

	var u domain.User
	err := row.Scan(&u.ID, &u.Email, &u.PasswordHash, &u.Name, &u.Role, &u.CreatedAt, &u.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("get user by id: %w", err)
	}
	return &u, nil
}

// ─── OrderRepository ─────────────────────────────────────────────────────────

type OrderRepository struct {
	db *DB
}

func NewOrderRepository(db *DB) *OrderRepository {
	return &OrderRepository{db: db}
}

// Create inserts an order AND its items in a single transaction.
// This is the classic "parent + children" SQL pattern tested in interviews.
func (r *OrderRepository) Create(ctx context.Context, order *domain.Order) error {
	return r.db.WithTransaction(ctx, func(tx pgx.Tx) error {
		// 1. Insert the order header
		orderQuery := `
			INSERT INTO orders (id, user_id, status, total_price, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6)
		`
		_, err := tx.Exec(ctx, orderQuery,
			order.ID, order.UserID, order.Status,
			order.TotalPrice, order.CreatedAt, order.UpdatedAt,
		)
		if err != nil {
			return fmt.Errorf("insert order: %w", err)
		}

		// 2. Bulk-insert all items using pgx's SendBatch for efficiency.
		//    SendBatch pipelines multiple statements in one network round-trip.
		batch := &pgx.Batch{}
		itemQuery := `
			INSERT INTO order_items (order_id, product_id, name, quantity, unit_price)
			VALUES ($1, $2, $3, $4, $5)
		`
		for _, item := range order.Items {
			batch.Queue(itemQuery, order.ID, item.ProductID, item.Name, item.Quantity, item.UnitPrice)
		}

		results := tx.SendBatch(ctx, batch)
		defer results.Close()

		for i := range order.Items {
			if _, err := results.Exec(); err != nil {
				return fmt.Errorf("insert order item[%d]: %w", i, err)
			}
		}
		return results.Close()
	})
}

// GetByID fetches an order with all its items using a JOIN.
func (r *OrderRepository) GetByID(ctx context.Context, id uuid.UUID) (*domain.Order, error) {
	// Fetch the order header first
	orderQuery := `
		SELECT id, user_id, status, total_price, created_at, updated_at
		FROM orders WHERE id = $1
	`
	row := r.db.Pool.QueryRow(ctx, orderQuery, id)
	var o domain.Order
	if err := row.Scan(&o.ID, &o.UserID, &o.Status, &o.TotalPrice, &o.CreatedAt, &o.UpdatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	// Fetch items separately (avoids cartesian product when order has many items)
	itemsQuery := `
		SELECT product_id, name, quantity, unit_price
		FROM order_items WHERE order_id = $1
	`
	rows, err := r.db.Pool.Query(ctx, itemsQuery, id)
	if err != nil {
		return nil, fmt.Errorf("query order items: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var item domain.OrderItem
		if err := rows.Scan(&item.ProductID, &item.Name, &item.Quantity, &item.UnitPrice); err != nil {
			return nil, err
		}
		o.Items = append(o.Items, item)
	}
	return &o, rows.Err()
}

// ListByUser returns all orders for a user with pagination.
// LIMIT/OFFSET is the simplest approach; keyset pagination is better at scale.
func (r *OrderRepository) ListByUser(ctx context.Context, userID uuid.UUID, limit, offset int) ([]domain.Order, error) {
	query := `
		SELECT id, user_id, status, total_price, created_at, updated_at
		FROM orders
		WHERE user_id = $1
		ORDER BY created_at DESC
		LIMIT $2 OFFSET $3
	`
	rows, err := r.db.Pool.Query(ctx, query, userID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []domain.Order
	for rows.Next() {
		var o domain.Order
		if err := rows.Scan(&o.ID, &o.UserID, &o.Status, &o.TotalPrice, &o.CreatedAt, &o.UpdatedAt); err != nil {
			return nil, err
		}
		orders = append(orders, o)
	}
	return orders, rows.Err()
}

// UpdateStatus changes an order's status using optimistic update.
func (r *OrderRepository) UpdateStatus(ctx context.Context, id uuid.UUID, status domain.OrderStatus) error {
	query := `
		UPDATE orders SET status = $1, updated_at = $2
		WHERE id = $3
	`
	tag, err := r.db.Pool.Exec(ctx, query, status, time.Now().UTC(), id)
	if err != nil {
		return fmt.Errorf("update order status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// ─── helpers ─────────────────────────────────────────────────────────────────

func isUniqueViolation(err error) bool {
	// pgconn.PgError has a Code field; 23505 = unique_violation
	type pgErr interface{ SQLState() string }
	var pe pgErr
	if errors.As(err, &pe) {
		return pe.SQLState() == "23505"
	}
	return false
}
