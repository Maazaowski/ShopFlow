// Transactions — advanced patterns for reliable data mutations.
//
// Interview concepts:
//   - BEGIN / COMMIT / ROLLBACK lifecycle
//   - Passing the transaction via a callback (functional style) avoids
//     "forgot to rollback" bugs — the wrapper always rolls back on error.
//   - Savepoints for nested logical transactions within one DB transaction
//   - SELECT FOR UPDATE for pessimistic locking (prevents lost updates)
package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// WithTransaction runs fn inside a BEGIN/COMMIT block.
// If fn returns an error the transaction is rolled back automatically.
// This is the safest pattern — callers can never forget to call Rollback.
func (db *DB) WithTransaction(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}

	// Deferred rollback is a no-op after a successful commit.
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(ctx)
			panic(p) // re-panic after rollback
		}
	}()

	if err := fn(tx); err != nil {
		if rbErr := tx.Rollback(ctx); rbErr != nil {
			return fmt.Errorf("tx err: %v, rollback err: %w", err, rbErr)
		}
		return err
	}

	return tx.Commit(ctx)
}

// WithSerializableTransaction runs fn with SERIALIZABLE isolation.
// Use when you need full ACID: prevents phantom reads & write skew.
// More expensive — only use for critical financial operations.
func (db *DB) WithSerializableTransaction(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := db.Pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel: pgx.Serializable,
	})
	if err != nil {
		return fmt.Errorf("begin serializable transaction: %w", err)
	}

	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(ctx)
			panic(p)
		}
	}()

	if err := fn(tx); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return tx.Commit(ctx)
}

// LockOrderForUpdate does a SELECT FOR UPDATE to prevent concurrent modifications.
// Classic pattern for inventory deduction: read → check → update, all locked.
//
// Example use case: two requests try to cancel the same order simultaneously.
// Without FOR UPDATE both see status="pending", both proceed, causing a double-cancel.
func (db *DB) LockOrderForUpdate(ctx context.Context, tx pgx.Tx, orderID string) error {
	query := `SELECT id FROM orders WHERE id = $1 FOR UPDATE`
	row := tx.QueryRow(ctx, query, orderID)
	var id string
	return row.Scan(&id)
}

// SavepointExample demonstrates named savepoints for partial rollbacks.
// Useful when you want to attempt a risky sub-operation and roll it back
// without aborting the whole parent transaction.
func SavepointExample(ctx context.Context, tx pgx.Tx) error {
	// Create a savepoint before the risky operation
	if _, err := tx.Exec(ctx, "SAVEPOINT my_savepoint"); err != nil {
		return err
	}

	// Attempt the risky operation ...
	_, err := tx.Exec(ctx, "INSERT INTO audit_log (action) VALUES ($1)", "risky_action")
	if err != nil {
		// Roll back only to the savepoint, not the whole transaction
		if _, rbErr := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT my_savepoint"); rbErr != nil {
			return rbErr
		}
		// The outer transaction is still alive — we can continue or return the sub-error
		return fmt.Errorf("risky op failed (rolled back to savepoint): %w", err)
	}

	// Release the savepoint now that the risky op succeeded
	_, err = tx.Exec(ctx, "RELEASE SAVEPOINT my_savepoint")
	return err
}
