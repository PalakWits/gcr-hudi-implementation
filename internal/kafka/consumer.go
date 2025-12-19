package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/IBM/sarama"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"adapter/internal/config"
)

type PointerMessage struct {
	Bucket    string `json:"bucket"`
	ObjectKey string `json:"object_key"`
}

type Consumer struct {
	Client          sarama.ConsumerGroup
	Topic           string
	ProducerMinio   *minio.Client
	ConsumerMinio   *minio.Client
	SparkSubmitFunc func(string) error
}

func NewConsumer(cfg *config.Config, sparkSubmitFunc func(string) error) (*Consumer, error) {
	consumerConfig := sarama.NewConfig()
	consumerConfig.Consumer.Return.Errors = true
	consumerConfig.Consumer.Offsets.Initial = sarama.OffsetOldest

	client, err := sarama.NewConsumerGroup([]string{cfg.Kafka.BootstrapServers}, "gcr_consumer_group", consumerConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka consumer group: %w", err)
	}

	fmt.Printf("Producer MinIO Endpoint: %s", cfg.ProducerStorage.Endpoint)
	producerMinio, err := minio.New(cfg.ProducerStorage.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.ProducerStorage.AccessKey, cfg.ProducerStorage.SecretKey, ""),
		Secure: false,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create producer minio client: %w", err)
	}

	fmt.Printf("Consumer MinIO Endpoint: %s", cfg.Storage.Endpoint)
	consumerMinio, err := minio.New(cfg.Storage.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.Storage.AccessKey, cfg.Storage.SecretKey, ""),
		Secure: false,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer minio client: %w", err)
	}

	return &Consumer{
		Client:          client,
		Topic:           cfg.Kafka.Topic,
		ProducerMinio:   producerMinio,
		ConsumerMinio:   consumerMinio,
		SparkSubmitFunc: sparkSubmitFunc,
	}, nil
}

func (c *Consumer) Start(ctx context.Context) {
	go func() {
		for err := range c.Client.Errors() {
			fmt.Printf("Error from consumer client: %v\n", err)
		}
	}()

	go func() {
		for {
			fmt.Println("Attempting to join consumer group and start consuming...")
			if err := c.Client.Consume(ctx, []string{c.Topic}, c); err != nil {
				fmt.Printf("Error from consumer: %v\n", err)
			}
			// check if context was cancelled, signaling that the consumer should stop
			if ctx.Err() != nil {
				fmt.Println("Context cancelled, stopping consumer.")
				return
			}
			fmt.Println("Consumer loop finished, re-balancing...")
		}
	}()
}

func (c *Consumer) Setup(sarama.ConsumerGroupSession) error {
	fmt.Println("Consumer group setup completed")
	return nil
}

func (c *Consumer) Cleanup(sarama.ConsumerGroupSession) error {
	fmt.Println("Consumer group cleanup completed")
	return nil
}

func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for message := range claim.Messages() {
		fmt.Printf("Received message from Kafka: Topic=%s, Partition=%d, Offset=%d\n", message.Topic, message.Partition, message.Offset)
		fmt.Printf("Raw Kafka message payload: %s\n", string(message.Value))

		var p PointerMessage
		if err := json.Unmarshal(message.Value, &p); err != nil {
			fmt.Printf("failed to unmarshal message: %v", err)
			session.MarkMessage(message, "")
			continue
		}
		fmt.Printf("Parsed pointer message: %+v", p)

		// Ensure the directory exists
		dir := filepath.Dir(fmt.Sprintf("./shared-data/%s", p.ObjectKey))
		if err := os.MkdirAll(dir, 0755); err != nil {
			fmt.Printf("failed to create directory: %v\n", err)
			session.MarkMessage(message, "")
			continue
		}

		filePath := fmt.Sprintf("./shared-data/%s", p.ObjectKey)
		fmt.Printf("Starting download from producer MinIO: bucket=%s, key=%s to path %s\n", p.Bucket, p.ObjectKey, filePath)
		err := c.ProducerMinio.FGetObject(context.Background(), p.Bucket, p.ObjectKey, filePath, minio.GetObjectOptions{})
		if err != nil {
			fmt.Printf("failed to download file from producer minio: %v", err)
			continue
		}

		fmt.Printf("Successfully downloaded %s from bucket %s", p.ObjectKey, p.Bucket)

		// Persist to consumer's MinIO for processing
		fmt.Printf("Starting upload to consumer MinIO: bucket=warehouse, key=%s", p.ObjectKey)
		_, err = c.ConsumerMinio.FPutObject(context.Background(), "warehouse", p.ObjectKey, filePath, minio.PutObjectOptions{})
		if err != nil {
			fmt.Printf("failed to upload file to consumer minio: %v", err)
			continue
		}

		fmt.Printf("Successfully uploaded %s to consumer's warehouse bucket", p.ObjectKey)

		// Submit to Spark for processing
		fmt.Printf("Submitting Spark job for file: %s", filePath)
		if err := c.SparkSubmitFunc(filePath); err != nil {
			fmt.Printf("failed to submit spark job: %v", err)
		} else {
			fmt.Printf("Successfully submitted spark job for %s", p.ObjectKey)
		}

		session.MarkMessage(message, "")
	}
	return nil
}
