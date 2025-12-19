package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"adapter/internal/config"
	"adapter/internal/kafka"
	"adapter/internal/spark"
	"adapter/pkg/hudi"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg, err := config.LoadConfig()
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	// Initialize Hudi client
	hudiClient := hudi.NewClient(cfg.Trino.URL)

	// Start Compaction Scheduler in a goroutine
	log.Println("Starting Hudi Compaction Scheduler...")
	scheduler := hudi.NewCompactionScheduler(hudiClient, []string{
		fmt.Sprintf("s3a://%s/search_events", cfg.Storage.Buckets.MoR),
	})
	go scheduler.Start(ctx)
	log.Println("Hudi Compaction Scheduler started.")

	// Initialize Spark Submitter
	sparkSubmitter := spark.NewSparkSubmitter(cfg)

	// Initialize and start Kafka Consumer
	consumer, err := kafka.NewConsumer(cfg, sparkSubmitter.SubmitJob)
	if err != nil {
		log.Fatalf("failed to create kafka consumer: %v", err)
	}
	consumer.Start(ctx)
	log.Println("Kafka consumer started")

	// Wait for termination signal
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)
	<-sigchan

	log.Println("Shutting down...")
}

/*
import (
	"context"
	"fmt"
	"log"
	"time"

	"adapter/pkg/hudi"
)

func main() {
	ctx := context.Background()

	// Initialize client for Trino queries
	client := hudi.NewClient("http://localhost:8080")

	// Example 1: Batch Upsert
	fmt.Println("=== EXAMPLE 1: Batch Upsert ===")
	if err := exampleUpsert(ctx, client); err != nil {
		log.Fatalf("Upsert example failed: %v", err)
	}

	// Example 2: Incremental Query
	fmt.Println("\n=== EXAMPLE 2: Incremental Query ===")
	if err := exampleIncrementalQuery(ctx, client); err != nil {
		log.Fatalf("Incremental query example failed: %v", err)
	}

	// Example 3: Trino Analytics
	fmt.Println("\n=== EXAMPLE 3: Trino Analytics ===")
	if err := exampleTrinoQuery(ctx, client); err != nil {
		log.Fatalf("Trino query example failed: %v", err)
	}

	// Example 4: Start Compaction Scheduler
	fmt.Println("\n=== EXAMPLE 4: Starting Compaction Scheduler ===")
	scheduler := hudi.NewCompactionScheduler(client, []string{
		"s3a://hudi-mor/products",
	})
	go scheduler.Start(ctx)

	// Keep the application running to allow the scheduler to work
	fmt.Println("\nApplication running. Scheduler is active. Press Ctrl+C to exit.")
	select {}
}

func exampleUpsert(ctx context.Context, client *hudi.Client) error {
	writer := hudi.NewWriter(client)

	// Sample data
	products := []hudi.Product{
		{ID: 1, Name: "Widget", Category: "Tools", Price: 19.99, UpdatedAt: time.Now()},
		{ID: 2, Name: "Gadget", Category: "Electronics", Price: 49.99, UpdatedAt: time.Now()},
		{ID: 3, Name: "Doohickey", Category: "Tools", Price: 9.99, UpdatedAt: time.Now()},
	}

	params := hudi.UpsertParams{
		TableName:       "products",
		TablePath:       "s3a://hudi-mor/products",
		RecordKeyField:  "id",
		PrecombineField: "updated_at",
		TableType:       "MERGE_ON_READ",
	}

	result, err := writer.Upsert(ctx, params, products)
	if err != nil {
		return err
	}

	fmt.Printf("Upsert completed:\n")
	fmt.Printf("  Commit Time: %s\n", result.CommitTime)
	fmt.Printf("  Duration: %v\n", result.Duration)

	// Give some time for the write to be reflected
	time.Sleep(2 * time.Second)

	return nil
}

func exampleIncrementalQuery(ctx context.Context, client *hudi.Client) error {
	reader := hudi.NewReader(client)

	// First, get the latest commit time to use as the beginning of our window
	latestCommit, err := reader.GetLatestCommitTime(ctx, "s3a://hudi-mor/products")
	if err != nil {
		return fmt.Errorf("could not get latest commit time: %w", err)
	}
	fmt.Printf("Querying for changes since commit: %s\n", latestCommit)

	// Query for changes since the latest commit
	params := hudi.IncrementalQueryParams{
		TablePath:      "s3a://hudi-mor/products",
		BeginTimestamp: latestCommit,
	}

	result, err := reader.IncrementalQuery(ctx, params)
	if err != nil {
		return err
	}

	fmt.Printf("Incremental query completed:\n")
	fmt.Printf("  Records Found: %d\n", result.RecordCount)
	fmt.Printf("  Duration: %v\n", result.Duration)

	for i, record := range result.Records {
		fmt.Printf("  Record %d: %+v\n", i+1, record)
	}

	return nil
}

func exampleTrinoQuery(ctx context.Context, client *hudi.Client) error {
	// It may take a moment for compaction to run and for Trino to see the data.
	// In a real scenario, you would wait for a successful compaction notification.
	fmt.Println("Waiting 30 seconds for data to be visible in Trino...")
	time.Sleep(30 * time.Second)

	query := `
        SELECT
            category,
            COUNT(*) as product_count,
            AVG(price) as avg_price
        FROM hudi.default.products
        GROUP BY category
        ORDER BY product_count DESC
    `

	result, err := client.TrinoQuery(ctx, query)
	if err != nil {
		return err
	}

	fmt.Printf("Trino query completed:\n")
	fmt.Printf("  Columns: %v\n", result.Columns)
	fmt.Printf("  Rows: %d\n", result.RowCount)

	for i, row := range result.Data {
		fmt.Printf("  Row %d: %v\n", i+1, row)
	}

	return nil
}
*/
