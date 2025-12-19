package hudi

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// CompactionScheduler handles automatic compaction for MoR tables
type CompactionScheduler struct {
	client        *Client
	tables        []string
	interval      time.Duration
	businessHours struct {
		start int
		end   int
	}
	stop chan bool
}

// NewCompactionScheduler creates a new compaction scheduler
func NewCompactionScheduler(client *Client, tables []string) *CompactionScheduler {
	return &CompactionScheduler{
		client:   client,
		tables:   tables,
		interval: 10 * time.Minute, // Default interval
		businessHours: struct {
			start int
			end   int
		}{start: 9, end: 18}, // Default business hours (9 AM to 6 PM)
		stop: make(chan bool),
	}
}

// SetInterval sets the compaction interval
func (s *CompactionScheduler) SetInterval(interval time.Duration) {
	s.interval = interval
}

// SetBusinessHours sets the business hours for compaction
func (s *CompactionScheduler) SetBusinessHours(start, end int) {
	s.businessHours.start = start
	s.businessHours.end = end
}

// Start begins the compaction scheduler loop
func (s *CompactionScheduler) Start(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stop:
			return
		case <-ticker.C:
			if s.isBusinessHours() {
				for _, table := range s.tables {
					fmt.Printf("Compacting table: %s\n", table)
					result, err := s.CompactTable(ctx, table)
					if err != nil {
						fmt.Printf("Error compacting table %s: %v\n", table, err)
					} else {
						fmt.Printf("Compaction result for %s: %+v\n", table, result)
					}
				}
			}
		}
	}
}

// Stop halts the compaction scheduler
func (s *CompactionScheduler) Stop() {
	s.stop <- true
}

// isBusinessHours checks if the current time is within business hours
func (s *CompactionScheduler) isBusinessHours() bool {
	now := time.Now()
	hour := now.Hour()
	return hour >= s.businessHours.start && hour < s.businessHours.end
}

// CompactionResult holds the result of a compaction operation
type CompactionResult struct {
	TablePath      string
	CommitTime     string
	FilesCompacted int
	Duration       time.Duration
	Success        bool
}

// CompactTable performs compaction on a single Hudi table
func (s *CompactionScheduler) CompactTable(ctx context.Context, tablePath string) (*CompactionResult, error) {
	start := time.Now()

	code := buildCompactionScript(tablePath)

	script := PySparkScript{
		Name: "compaction",
		Code: code,
	}

	output, err := script.Execute(ctx,
		"/opt/bitnami/spark/jars/hudi/hudi-spark3.5-bundle_2.12-0.15.0.jar",
		"--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
		"--conf", "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
		"--conf", "spark.hadoop.fs.s3a.access.key=minioadmin",
		"--conf", "spark.hadoop.fs.s3a.secret.key=minioadmin",
		"--conf", "spark.hadoop.fs.s3a.path.style.access=true",
	)
	if err != nil {
		return nil, fmt.Errorf("compaction failed: %w", err)
	}

	commitTime := strings.TrimSpace(output)

	return &CompactionResult{
		TablePath:      tablePath,
		CommitTime:     commitTime,
		Duration:       time.Since(start),
		Success:        true,
		FilesCompacted: 0, // Placeholder
	}, nil
}

func buildCompactionScript(tablePath string) string {
	return fmt.Sprintf(`
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("HudiCompaction").getOrCreate()

hudi_options = {
    'hoodie.datasource.write.operation': 'compact',
    'hoodie.compact.inline': 'false',
    'hoodie.compact.schedule.inline': 'true'
}

# Run compaction
spark.read.format("hudi").load("%s").write.format("hudi").options(**hudi_options).mode("append").save("%s")

# Get the latest commit and print it to stdout
commits = spark.read.format("hudi").load("%s").select("_hoodie_commit_time").distinct()
latest_commit = commits.agg({"_hoodie_commit_time": "max"}).collect()[0][0]
print(latest_commit)

spark.stop()
`, tablePath, tablePath, tablePath)
}
