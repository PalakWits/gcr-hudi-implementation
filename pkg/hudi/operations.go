package hudi

import (
	"context"
	"fmt"
	"time"
)

// CorrectnessRail performs windowed pull for correctness validation
func CorrectnessRail(ctx context.Context, client *Client, tablePath string, sinceTime time.Time) ([]map[string]interface{}, error) {
	reader := NewReader(client)

	// Perform incremental query
	params := IncrementalQueryParams{
		TablePath:      tablePath,
		BeginTimestamp: sinceTime.Format("20060102150405"),
	}

	result, err := reader.IncrementalQuery(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("incremental query failed: %w", err)
	}

	return result.Records, nil
}
