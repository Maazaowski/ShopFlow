// Package mongo wraps the official MongoDB Go driver.
//
// Interview concepts:
//   - MongoDB is a document database: schema-flexible, horizontally scalable
//   - Use it for: product catalogs, logs, content, varied-schema documents
//   - Do NOT use it as a replacement for Postgres when you need ACID transactions
//     across multiple collections (it does support them since 4.0, but it's less
//     natural than relational DBs)
//   - Indexes are critical — an unindexed query is a collection scan (O(n))
package mongo

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"github.com/Maazaowski/ShopFlow/config"
)

// Client wraps the mongo client and exposes the target database.
type Client struct {
	client *mongo.Client
	db     *mongo.Database
}

// Connect establishes a connection and pings the server.
func Connect(ctx context.Context, cfg config.MongoConfig) (*Client, error) {
	opts := options.Client().
		ApplyURI(cfg.URI).
		SetConnectTimeout(10 * time.Second).
		SetServerSelectionTimeout(5 * time.Second).
		// Connection pool: max 10 connections per host
		SetMaxPoolSize(10).
		SetMinPoolSize(2)

	client, err := mongo.Connect(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("mongo: connect: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx, nil); err != nil {
		_ = client.Disconnect(ctx)
		return nil, fmt.Errorf("mongo: ping: %w", err)
	}

	return &Client{
		client: client,
		db:     client.Database(cfg.Database),
	}, nil
}

// Disconnect cleanly closes all connections.
func (c *Client) Disconnect(ctx context.Context) error {
	return c.client.Disconnect(ctx)
}

// Collection returns a handle to a named collection.
func (c *Client) Collection(name string) *mongo.Collection {
	return c.db.Collection(name)
}

// EnsureIndexes creates indexes needed for query performance.
// Always run at startup (CreateIndexes is idempotent).
//
// Interview tip: explain the different index types —
//   Single field, compound, text, geospatial, sparse, TTL, partial
func (c *Client) EnsureIndexes(ctx context.Context) error {
	products := c.Collection("products")

	indexes := []mongo.IndexModel{
		{
			// Single-field index on category for filtered queries
			Keys:    bson.D{{Key: "category", Value: 1}},
			Options: options.Index().SetName("idx_category"),
		},
		{
			// Compound index: category + price for category-filtered price sorts
			// Order matters: put equality fields first, range/sort fields last
			Keys: bson.D{
				{Key: "category", Value: 1},
				{Key: "price", Value: 1},
			},
			Options: options.Index().SetName("idx_category_price"),
		},
		{
			// Text index for full-text search on name and description
			// MongoDB creates a single text index per collection
			Keys: bson.D{
				{Key: "name", Value: "text"},
				{Key: "description", Value: "text"},
			},
			Options: options.Index().SetName("idx_text_search"),
		},
		{
			// TTL index on audit_log: auto-delete documents older than 30 days
			// MongoDB's built-in data expiry — no cron job needed
			Keys:    bson.D{{Key: "created_at", Value: 1}},
			Options: options.Index().SetName("idx_ttl_created").SetExpireAfterSeconds(30 * 24 * 60 * 60),
		},
	}

	_, err := products.Indexes().CreateMany(ctx, indexes)
	return err
}
