package hudi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Reader handles incremental queries to Hudi tables
type Reader struct {
	client *Client
}

// NewReader creates a new Hudi reader
func NewReader(client *Client) *Reader {
	return &Reader{
		client: client,
	}
}

// IncrementalQueryParams defines parameters for Hudi incremental queries
type IncrementalQueryParams struct {
	TablePath      string
	BeginTimestamp string // Start of window (required, format: YYYYMMDDHHMMSS)
	EndTimestamp   string // End of window (optional)
	MaxCommits     int    // Limit commits to scan (optional)
}

// IncrementalResult holds the result of an incremental query
type IncrementalResult struct {
	Records        []map[string]interface{}
	CommitsScanned []string // List of tC timestamps scanned
	RecordCount    int
	Duration       time.Duration
}

// IncrementalQuery performs a Hudi incremental query
func (r *Reader) IncrementalQuery(ctx context.Context, params IncrementalQueryParams) (*IncrementalResult, error) {
	start := time.Now()

	// Build PySpark script
	code := buildIncrementalQueryScript(params)

	script := PySparkScript{
		Name: "incremental_query",
		Code: code,
	}

	// Execute via spark-submit
	output, err := script.Execute(ctx)
	if err != nil {
		return nil, fmt.Errorf("incremental query failed: %w", err)
	}

	// The script prints a JSON array of records to stdout
	var records []map[string]interface{}
	if err := json.Unmarshal([]byte(output), &records); err != nil {
		return nil, fmt.Errorf("failed to parse JSON result from incremental query: %w\noutput: %s", err, output)
	}

	return &IncrementalResult{
		Records:     records,
		RecordCount: len(records),
		Duration:    time.Since(start),
	}, nil
}

func buildIncrementalQueryScript(params IncrementalQueryParams) string {
	readOptions := map[string]string{
		"hoodie.datasource.query.type":             "incremental",
		"hoodie.datasource.read.begin.instanttime": params.BeginTimestamp,
	}
	if params.EndTimestamp != "" {
		readOptions["hoodie.datasource.read.end.instanttime"] = params.EndTimestamp
	}
	if params.MaxCommits > 0 {
		readOptions["hoodie.datasource.read.max.commits"] = fmt.Sprintf("%d", params.MaxCommits)
	}

	return fmt.Sprintf(`
from pyspark.sql import SparkSession
import json

spark = SparkSession.builder.appName("HudiIncrementalQuery").getOrCreate()

hudi_options = {
    'hoodie.datasource.query.type': 'incremental',
    'hoodie.datasource.read.begin.instanttime': '%s'
}
if '%s':
    hudi_options['hoodie.datasource.read.end.instanttime'] = '%s'

# Read incremental data
df = spark.read.format("hudi").options(**hudi_options).load("%s")

# Collect results as JSON and print to stdout
results = [row.asDict() for row in df.collect()]
print(json.dumps(results))

spark.stop()
`, params.BeginTimestamp, params.EndTimestamp, params.EndTimestamp, params.TablePath)
}

// GetLatestCommitTime retrieves the latest commit time from a Hudi table
func (r *Reader) GetLatestCommitTime(ctx context.Context, tablePath string) (string, error) {
	code := fmt.Sprintf(`
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("HudiLatestCommit").getOrCreate()

commits = spark.read.format("hudi").load("%s").select("_hoodie_commit_time").distinct()
latest_commit = commits.agg({"_hoodie_commit_time": "max"}).collect()[0][0]
print(latest_commit)

spark.stop()
`, tablePath)

	script := PySparkScript{
		Name: "get_latest_commit",
		Code: code,
	}

	output, err := script.Execute(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to get latest commit time: %w", err)
	}

	return strings.TrimSpace(output), nil
}
