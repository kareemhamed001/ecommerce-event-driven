package mongo

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type NotificationRepository struct {
	client     *mongo.Client
	collection *mongo.Collection
}

func NewNotificationRepository(uri, dbName string) (*NotificationRepository, error) {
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

	return &NotificationRepository{
		client:     client,
		collection: client.Database(dbName).Collection("notifications"),
	}, nil
}

func (r *NotificationRepository) SaveNotification(ctx context.Context, topic, key, payload string) error {
	_, err := r.collection.InsertOne(ctx, bson.M{
		"topic":       topic,
		"message_key": key,
		"payload":     payload,
		"created_at":  time.Now().UTC(),
	})
	return err
}

func (r *NotificationRepository) Close(ctx context.Context) error {
	return r.client.Disconnect(ctx)
}
