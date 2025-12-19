package hudi

import "time"

// Product is an example data model for the 'products' table
type Product struct {
	ID        int       `json:"id"`
	Name      string    `json:"name"`
	Category  string    `json:"category"`
	Price     float64   `json:"price"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Order is an example data model for the 'orders' table
type Order struct {
	OrderID    string    `json:"order_id"`
	ProductID  int       `json:"product_id"`
	CustomerID int       `json:"customer_id"`
	Quantity   int       `json:"quantity"`
	OrderDate  time.Time `json:"order_date"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// LogEntry defines a structured log entry for observability
type LogEntry struct {
	Timestamp   time.Time
	Level       string
	Component   string
	Operation   string
	Duration    time.Duration
	RecordCount int
	CommitTime  string
	Error       string
}
