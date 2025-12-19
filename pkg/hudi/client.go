package hudi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Client handles interactions with Spark (via spark-submit) and Trino
type Client struct {
	trinoURL   string
	httpClient *http.Client
}

// NewClient creates a new Hudi client
func NewClient(trinoURL string) *Client {
	return &Client{
		trinoURL: trinoURL,
		httpClient: &http.Client{
			Timeout: 120 * time.Second,
		},
	}
}

// PySparkScript represents a Spark job to be executed
type PySparkScript struct {
	Name    string
	Code    string
	TempDir string // Directory for temporary script files
}

// Execute runs the PySpark script using 'docker exec spark-submit'
func (s *PySparkScript) Execute(ctx context.Context, jars ...string) (string, error) {
	// Create a temporary file for the script
	scriptFileName := fmt.Sprintf("%s_%s.py", s.Name, uuid.New().String())
	tempDir := s.TempDir
	if tempDir == "" {
		tempDir = "spark/jobs" // Default directory
	}
	scriptPath := filepath.Join(tempDir, scriptFileName)

	if err := os.WriteFile(scriptPath, []byte(s.Code), 0644); err != nil {
		return "", fmt.Errorf("failed to write temporary script: %w", err)
	}
	defer os.Remove(scriptPath) // Clean up the script file

	// The path inside the container
	containerScriptPath := fmt.Sprintf("/opt/bitnami/spark/jobs/%s", scriptFileName)

	// Construct the spark-submit command
	args := []string{
		"exec", "spark-master",
		"spark-submit",
		"--master", "spark://spark-master:7077",
	}
	if len(jars) > 0 {
		args = append(args, "--jars", strings.Join(jars, ","))
	}
	args = append(args, containerScriptPath)

	cmd := exec.CommandContext(ctx, "docker", args...)

	var outbuf, errbuf bytes.Buffer
	cmd.Stdout = &outbuf
	cmd.Stderr = &errbuf

	err := cmd.Run()

	stdout := outbuf.String()
	stderr := errbuf.String()

	if err != nil {
		return stdout, fmt.Errorf("spark-submit failed with error: %w\nstdout: %s\nstderr: %s", err, stdout, stderr)
	}
	if strings.Contains(stderr, "ERROR") || strings.Contains(stderr, "Exception") {
		return stdout, fmt.Errorf("spark job failed with stderr: %s", stderr)
	}

	return stdout, nil
}

// TrinoQueryResult represents a Trino query result
type TrinoQueryResult struct {
	Columns  []string
	Data     [][]interface{}
	Stats    map[string]interface{}
	RowCount int
}

// TrinoQuery executes a read-optimized SQL query via Trino
func (c *Client) TrinoQuery(ctx context.Context, query string) (*TrinoQueryResult, error) {
	return c.TrinoQueryWithCatalog(ctx, "hudi", "default", query)
}

// TrinoQueryWithCatalog executes a read-optimized SQL query via Trino with a specific catalog and schema
func (c *Client) TrinoQueryWithCatalog(ctx context.Context, catalog, schema, query string) (*TrinoQueryResult, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", c.trinoURL+"/v1/statement",
		bytes.NewBufferString(query))
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Trino-User", "admin")
	req.Header.Set("X-Trino-Catalog", catalog)
	req.Header.Set("X-Trino-Schema", schema)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute Trino query: %w", err)
	}
	defer resp.Body.Close()

	// Trino uses a multi-request protocol - need to follow nextUri
	var trinoResp struct {
		NextURI string `json:"nextUri"`
		Columns []struct {
			Name string `json:"name"`
		} `json:"columns"`
		Data  [][]interface{}        `json:"data"`
		Stats map[string]interface{} `json:"stats"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&trinoResp); err != nil {
		return nil, fmt.Errorf("failed to decode Trino response: %w", err)
	}

	result := &TrinoQueryResult{
		Data:  trinoResp.Data,
		Stats: trinoResp.Stats,
	}

	for _, col := range trinoResp.Columns {
		result.Columns = append(result.Columns, col.Name)
	}

	// Follow nextUri to get remaining results
	for trinoResp.NextURI != "" {
		req, err := http.NewRequestWithContext(ctx, "GET", trinoResp.NextURI, nil)
		if err != nil {
			break
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			break
		}

		if err := json.NewDecoder(resp.Body).Decode(&trinoResp); err != nil {
			resp.Body.Close()
			break
		}
		resp.Body.Close()

		if trinoResp.Data != nil {
			result.Data = append(result.Data, trinoResp.Data...)
		}
	}

	result.RowCount = len(result.Data)

	return result, nil
}
