package hudi

import (
	"context"
	"fmt"
	"strings"
)

// Reconciler handles table comparison and diff detection
type Reconciler struct {
	client *Client
}

// NewReconciler creates a new Reconciler
func NewReconciler(client *Client) *Reconciler {
	return &Reconciler{client: client}
}

// ReconciliationParams defines parameters for a reconciliation operation
type ReconciliationParams struct {
	LeftTable     string
	RightTable    string
	KeyField      string   // Field to join on (e.g., "id")
	CompareFields []string // Fields to compare (optional, if empty compare all)
}

// ReconciliationResult holds the result of a reconciliation
type ReconciliationResult struct {
	MissingInLeft  []map[string]interface{}
	MissingInRight []map[string]interface{}
	Mismatches     []map[string]interface{}
	MatchCount     int
}

// Reconcile compares two tables and returns the differences
func (r *Reconciler) Reconcile(ctx context.Context, params ReconciliationParams) (*ReconciliationResult, error) {
	// Build the reconciliation query
	query, err := r.buildReconciliationQuery(params)
	if err != nil {
		return nil, fmt.Errorf("failed to build reconciliation query: %w", err)
	}

	// Execute the query via Trino
	result, err := r.client.TrinoQuery(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("reconciliation query failed: %w", err)
	}

	// Process the results
	return r.processReconciliationResult(result)
}

// buildReconciliationQuery constructs the SQL for reconciliation
func (r *Reconciler) buildReconciliationQuery(params ReconciliationParams) (string, error) {
	var compareFields string
	if len(params.CompareFields) > 0 {
		var conditions []string
		for _, field := range params.CompareFields {
			conditions = append(conditions, fmt.Sprintf("l.%s != r.%s", field, field))
		}
		compareFields = strings.Join(conditions, " OR ")
	} else {
		// This is a simplification. A real implementation would need to
		// dynamically construct a checksum or compare all fields.
		// For now, we assume a 'checksum' field exists if no compare fields are provided.
		compareFields = "l.checksum != r.checksum"
	}

	query := fmt.Sprintf(`
SELECT
    COALESCE(l.%s, r.%s) as key,
    CASE
        WHEN l.%s IS NULL THEN 'MISSING_IN_LEFT'
        WHEN r.%s IS NULL THEN 'MISSING_IN_RIGHT'
        WHEN %s THEN 'MISMATCH'
        ELSE 'MATCH'
    END as status,
    l.* as left_record,
    r.* as right_record
FROM %s l
FULL OUTER JOIN %s r ON l.%s = r.%s
WHERE l.%s IS NULL
   OR r.%s IS NULL
   OR %s
`, params.KeyField, params.KeyField, params.KeyField, params.KeyField, compareFields, params.LeftTable, params.RightTable, params.KeyField, params.KeyField, params.KeyField, params.KeyField, compareFields)

	return query, nil
}

// processReconciliationResult categorizes the rows from the reconciliation query
func (r *Reconciler) processReconciliationResult(trinoResult *TrinoQueryResult) (*ReconciliationResult, error) {
	result := &ReconciliationResult{}
	statusIndex := -1
	for i, col := range trinoResult.Columns {
		if col == "status" {
			statusIndex = i
			break
		}
	}

	if statusIndex == -1 {
		return nil, fmt.Errorf("status column not found in reconciliation result")
	}

	for _, row := range trinoResult.Data {
		status, ok := row[statusIndex].(string)
		if !ok {
			continue
		}

		record := make(map[string]interface{})
		for i, col := range trinoResult.Columns {
			record[col] = row[i]
		}

		switch status {
		case "MISSING_IN_LEFT":
			result.MissingInLeft = append(result.MissingInLeft, record)
		case "MISSING_IN_RIGHT":
			result.MissingInRight = append(result.MissingInRight, record)
		case "MISMATCH":
			result.Mismatches = append(result.Mismatches, record)
		case "MATCH":
			result.MatchCount++
		}
	}

	return result, nil
}
