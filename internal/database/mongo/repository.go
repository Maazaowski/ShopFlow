// MongoDB product repository — CRUD + Aggregation pipeline examples.
//
// Interview concepts:
//   - Filter documents with bson.D (ordered) vs bson.M (unordered map)
//   - Projection: only fetch fields you need (reduces network I/O)
//   - Aggregation pipeline: $match → $group → $sort → $limit
//     MongoDB's equivalent of SELECT ... GROUP BY ... ORDER BY
//   - Upsert: insert if not found, update if found (atomic)
//   - Transactions across multiple collections (replica set required)
package mongo

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"github.com/Maazaowski/ShopFlow/internal/domain"
)

var ErrNotFound = errors.New("document not found")

// ProductRepository handles product catalog operations.
type ProductRepository struct {
	col *mongo.Collection
}

func NewProductRepository(client *Client) *ProductRepository {
	return &ProductRepository{col: client.Collection("products")}
}

// Create inserts a new product document.
func (r *ProductRepository) Create(ctx context.Context, p *domain.Product) error {
	p.CreatedAt = time.Now().UTC()
	p.UpdatedAt = time.Now().UTC()

	result, err := r.col.InsertOne(ctx, p)
	if err != nil {
		return fmt.Errorf("mongo insert product: %w", err)
	}

	// MongoDB auto-generates _id if you don't provide one
	if oid, ok := result.InsertedID.(primitive.ObjectID); ok {
		p.ID = oid.Hex()
	}
	return nil
}

// GetByID fetches a single product by its string ID (converted to ObjectID).
func (r *ProductRepository) GetByID(ctx context.Context, id string) (*domain.Product, error) {
	oid, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return nil, fmt.Errorf("invalid product id: %w", err)
	}

	filter := bson.D{{Key: "_id", Value: oid}}
	var p domain.Product
	err = r.col.FindOne(ctx, filter).Decode(&p)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, ErrNotFound
	}
	return &p, err
}

// ListByCategory returns products in a category with pagination and projection.
func (r *ProductRepository) ListByCategory(ctx context.Context, category string, limit, skip int64) ([]domain.Product, error) {
	filter := bson.D{{Key: "category", Value: category}}

	// Projection: only return fields we need (saves bandwidth)
	projection := bson.D{
		{Key: "name", Value: 1},
		{Key: "price", Value: 1},
		{Key: "stock", Value: 1},
		{Key: "category", Value: 1},
	}

	opts := options.Find().
		SetProjection(projection).
		SetLimit(limit).
		SetSkip(skip).
		SetSort(bson.D{{Key: "price", Value: 1}}) // ascending price

	cursor, err := r.col.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var products []domain.Product
	if err := cursor.All(ctx, &products); err != nil {
		return nil, err
	}
	return products, nil
}

// Search uses the text index for full-text search.
// MongoDB scores results by relevance — sort by { score: { $meta: "textScore" } }.
func (r *ProductRepository) Search(ctx context.Context, query string) ([]domain.Product, error) {
	filter := bson.D{{Key: "$text", Value: bson.D{{Key: "$search", Value: query}}}}

	// Include the text score in results and sort by it
	scoreProjection := bson.D{{Key: "score", Value: bson.D{{Key: "$meta", Value: "textScore"}}}}
	opts := options.Find().
		SetProjection(scoreProjection).
		SetSort(bson.D{{Key: "score", Value: bson.D{{Key: "$meta", Value: "textScore"}}}}).
		SetLimit(20)

	cursor, err := r.col.Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var products []domain.Product
	return products, cursor.All(ctx, &products)
}

// Upsert updates a product if it exists, inserts it if not.
// Uses $set to update only provided fields, $setOnInsert for initial values.
func (r *ProductRepository) Upsert(ctx context.Context, p *domain.Product) error {
	filter := bson.D{{Key: "name", Value: p.Name}}
	update := bson.D{
		{Key: "$set", Value: bson.D{
			{Key: "price", Value: p.Price},
			{Key: "stock", Value: p.Stock},
			{Key: "updated_at", Value: time.Now().UTC()},
		}},
		{Key: "$setOnInsert", Value: bson.D{
			{Key: "category", Value: p.Category},
			{Key: "created_at", Value: time.Now().UTC()},
		}},
	}
	opts := options.Update().SetUpsert(true)
	_, err := r.col.UpdateOne(ctx, filter, update, opts)
	return err
}

// ─── Aggregation Pipeline ─────────────────────────────────────────────────────

// CategoryStats uses an aggregation pipeline to compute per-category stats.
// This is the MongoDB equivalent of:
//   SELECT category, COUNT(*), AVG(price), SUM(stock)
//   FROM products GROUP BY category ORDER BY product_count DESC
func (r *ProductRepository) CategoryStats(ctx context.Context) ([]CategoryStat, error) {
	pipeline := mongo.Pipeline{
		// Stage 1: $match — filter documents (optional here, shows the pattern)
		{{Key: "$match", Value: bson.D{{Key: "stock", Value: bson.D{{Key: "$gt", Value: 0}}}}}},

		// Stage 2: $group — aggregate by category
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$category"},
			{Key: "product_count", Value: bson.D{{Key: "$sum", Value: 1}}},
			{Key: "avg_price", Value: bson.D{{Key: "$avg", Value: "$price"}}},
			{Key: "total_stock", Value: bson.D{{Key: "$sum", Value: "$stock"}}},
			{Key: "min_price", Value: bson.D{{Key: "$min", Value: "$price"}}},
			{Key: "max_price", Value: bson.D{{Key: "$max", Value: "$price"}}},
		}}},

		// Stage 3: $sort — order by product count descending
		{{Key: "$sort", Value: bson.D{{Key: "product_count", Value: -1}}}},

		// Stage 4: $limit — top 10 categories
		{{Key: "$limit", Value: 10}},

		// Stage 5: $project — reshape the output document
		{{Key: "$project", Value: bson.D{
			{Key: "_id", Value: 0},
			{Key: "category", Value: "$_id"},
			{Key: "product_count", Value: 1},
			{Key: "avg_price", Value: bson.D{{Key: "$round", Value: bson.A{"$avg_price", 2}}}},
			{Key: "total_stock", Value: 1},
		}}},
	}

	cursor, err := r.col.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var stats []CategoryStat
	return stats, cursor.All(ctx, &stats)
}

// CategoryStat is the output shape of the aggregation above.
type CategoryStat struct {
	Category     string  `bson:"category"`
	ProductCount int     `bson:"product_count"`
	AvgPrice     float64 `bson:"avg_price"`
	TotalStock   int     `bson:"total_stock"`
}

// PriceHistogram bins products into price ranges using $bucket.
// Shows $bucket — a powerful aggregation stage for histograms / analytics.
func (r *ProductRepository) PriceHistogram(ctx context.Context) ([]bson.M, error) {
	pipeline := mongo.Pipeline{
		{{Key: "$bucket", Value: bson.D{
			{Key: "groupBy", Value: "$price"},
			{Key: "boundaries", Value: bson.A{0, 25, 50, 100, 250, 500, 1000}},
			{Key: "default", Value: "1000+"},
			{Key: "output", Value: bson.D{
				{Key: "count", Value: bson.D{{Key: "$sum", Value: 1}}},
				{Key: "avg_price", Value: bson.D{{Key: "$avg", Value: "$price"}}},
			}},
		}}},
	}

	cursor, err := r.col.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var results []bson.M
	return results, cursor.All(ctx, &results)
}
