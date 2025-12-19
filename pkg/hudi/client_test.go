package hudi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClient_TrinoQuery(t *testing.T) {
	// Setup a mock Trino server
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Respond with a valid Trino result
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{
			"columns": [{"name": "col1"}, {"name": "col2"}],
			"data": [["val1", "val2"]],
			"stats": {"state": "FINISHED", "rowCount": 1}
		}`))
	}))
	defer server.Close()

	// Create a new client pointing to the mock server
	client := NewClient(server.URL)

	// Execute the query
	result, err := client.TrinoQuery(context.Background(), "SELECT * FROM table")
	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}

	// Validate the result
	if result == nil {
		t.Fatal("Expected a result, got nil")
	}
	if len(result.Columns) != 2 {
		t.Errorf("Expected 2 columns, got %d", len(result.Columns))
	}
	if result.RowCount != 1 {
		t.Errorf("Expected 1 row, got %d", result.RowCount)
	}
	if result.Data[0][0] != "val1" {
		t.Errorf("Expected data 'val1', got %v", result.Data[0][0])
	}
}

// Note: Testing the PySparkScript.Execute method requires 'docker' to be running and
// is considered an integration test. It is not included in this unit test file.
