package hudi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Writer handles batch upserts to Hudi tables
type Writer struct {
	client *Client
}

// NewWriter creates a new Hudi writer
func NewWriter(client *Client) *Writer {
	return &Writer{
		client: client,
	}
}

// UpsertParams defines parameters for Hudi upsert operations
type UpsertParams struct {
	TableName       string
	TablePath       string // s3a://bucket/table
	RecordKeyField  string // e.g., "id"
	PrecombineField string // e.g., "updated_at"
	PartitionField  string // e.g., "date" (optional)
	TableType       string // "MERGE_ON_READ" or "COPY_ON_WRITE"
}

// UpsertResult holds the result of an upsert operation
type UpsertResult struct {
	CommitTime     string // The tC timestamp
	RecordsWritten int
	Duration       time.Duration
	Success        bool
	ErrorMessage   string
}

// Upsert performs a batch upsert operation
func (w *Writer) Upsert(ctx context.Context, params UpsertParams, records interface{}) (*UpsertResult, error) {
	start := time.Now()

	// Convert records to JSON
	jsonData, err := json.Marshal(records)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal records to JSON: %w", err)
	}

	// Build PySpark script
	code := buildUpsertScript(params, string(jsonData))

	script := PySparkScript{
		Name: "upsert",
		Code: code,
	}

	// Execute via spark-submit
	output, err := script.Execute(ctx)
	if err != nil {
		return &UpsertResult{
			Success:      false,
			ErrorMessage: err.Error(),
			Duration:     time.Since(start),
		}, nil
	}

	// Parse result to extract commit time
	commitTime := strings.TrimSpace(output)

	return &UpsertResult{
		CommitTime:     commitTime,
		RecordsWritten: 0, // Placeholder, would require more complex output parsing
		Duration:       time.Since(start),
		Success:        true,
	}, nil
}

// buildUpsertScript generates the PySpark code for the upsert operation
func buildUpsertScript(params UpsertParams, jsonData string) string {
	hudiOptions := map[string]string{
		"hoodie.table.name":                        params.TableName,
		"hoodie.datasource.write.recordkey.field":  params.RecordKeyField,
		"hoodie.datasource.write.precombine.field": params.PrecombineField,
		"hoodie.datasource.write.operation":        "upsert",
		"hoodie.datasource.write.table.type":       params.TableType,
		"hoodie.upsert.shuffle.parallelism":        "2",
		"hoodie.insert.shuffle.parallelism":        "2",
	}

	if params.PartitionField != "" {
		hudiOptions["hoodie.datasource.write.partitionpath.field"] = params.PartitionField
	}

	var optionsStr string
	for key, value := range hudiOptions {
		optionsStr += fmt.Sprintf(".option(\"%s\", \"%s\")", key, value)
	}

	// Using a raw string literal for the Python script template
	return fmt.Sprintf(`
from pyspark.sql import SparkSession
from pyspark.sql.functions import desc

# Initialize Spark Session
spark = SparkSession.builder.appName("HudiUpsert").getOrCreate()

# Create DataFrame from JSON
json_rdd = spark.sparkContext.parallelize([r'''%s'''])
df = spark.read.json(json_rdd)

# Hudi write options
hudi_options = {
    'hoodie.table.name': '%s',
    'hoodie.datasource.write.recordkey.field': '%s',
    'hoodie.datasource.write.precombine.field': '%s',
    'hoodie.datasource.write.operation': 'upsert',
    'hoodie.datasource.write.table.type': '%s',
    'hoodie.upsert.shuffle.parallelism': '2',
    'hoodie.insert.shuffle.parallelism': '2'
}
if '%s':
    hudi_options['hoodie.datasource.write.partitionpath.field'] = '%s'

# Write to Hudi
df.write.format("hudi").options(**hudi_options).mode("append").save("%s")

# Get the latest commit and print it to stdout
commits = spark.read.format("hudi").load("%s").select("_hoodie_commit_time").distinct()
latest_commit = commits.agg({"_hoodie_commit_time": "max"}).collect()[0][0]
print(latest_commit)

spark.stop()
`, jsonData, params.TableName, params.RecordKeyField, params.PrecombineField, params.TableType, params.PartitionField, params.PartitionField, params.TablePath, params.TablePath)
}
