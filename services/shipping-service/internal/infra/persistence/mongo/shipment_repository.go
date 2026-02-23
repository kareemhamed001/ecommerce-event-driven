package mongo

import (
	"context"
	"time"

	events "github.com/kareemhamed001/ecommerce-event-driven/pkg/kafka/events"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type ShipmentRepository struct {
	client     *mongo.Client
	collection *mongo.Collection
}

func NewShipmentRepository(uri, dbName string) (*ShipmentRepository, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}

	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, err
	}

	return &ShipmentRepository{
		client:     client,
		collection: client.Database(dbName).Collection("shipments"),
	}, nil
}

func (r *ShipmentRepository) SaveRequested(ctx context.Context, event events.ShippingRequestedEvent) error {
	_, err := r.collection.InsertOne(ctx, bson.M{
		"event_type": "shipping_requested",
		"event":      event,
		"created_at": time.Now().UTC(),
	})
	return err
}

func (r *ShipmentRepository) SaveCompleted(ctx context.Context, event events.ShippingCompletedEvent) error {
	_, err := r.collection.InsertOne(ctx, bson.M{
		"event_type": "shipping_completed",
		"event":      event,
		"created_at": time.Now().UTC(),
	})
	return err
}

func (r *ShipmentRepository) Close(ctx context.Context) error {
	return r.client.Disconnect(ctx)
}
