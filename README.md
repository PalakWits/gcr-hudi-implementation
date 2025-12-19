# Apache Hudi Data Pipeline Orchestrator

This repository contains a Go-based application for orchestrating a complete Apache Hudi data pipeline. It provides a reference implementation for batch upserts, incremental queries, and interactive analytics using a modern data stack.

## Architecture Overview

The system is composed of the following services, orchestrated by the Go application:

-   **MinIO**: S3-compatible object storage for Hudi tables.
-   **Apache Hudi**: Table format layer for ACID transactions, upserts, and incremental processing.
-   **Hive Metastore**: Centralized schema and metadata management, backed by PostgreSQL.
-   **Apache Spark + Livy**: Distributed write engine and incremental query engine, accessible via a REST API.
-   **Trino**: High-performance, interactive SQL query engine for read-optimized views.
-   **Go Application**: The central orchestrator that manages data flows, scheduling, and validation.

### Data Flow

```
Go Application
    ├─▶ SchemaGate (validation)
    ├─▶ Curated Writer (batch upserts via Spark/Livy)
    │      └─▶ Writes to Hudi MoR tables in MinIO
    │           └─▶ Creates commit markers (tC timestamps)
    ├─▶ Correctness Rails (incremental queries via Spark/Livy)
    │      └─▶ Reads changed rows since timestamp T
    └─▶ Ops Queries (interactive SQL via Trino)
           └─▶ Reads read-optimized snapshots (post-compaction)
```

## Quick Start

### Prerequisites

-   Docker and Docker Compose
-   Go 1.18+

### 1. Start the Infrastructure

```bash
docker-compose up -d
```

This will start all the required services: MinIO, PostgreSQL, Hive Metastore, Spark, Livy, and Trino.

### 2. Run the Go Application

```bash
go run cmd/main.go
```

The application will start and run a series of example operations, demonstrating the pipeline's capabilities.

## Configuration

The application is configured via environment variables. You can create a `.env` file based on the `.env.example` to manage your local configuration.

-   `LIVY_URL`: The URL for the Livy server (e.g., `http://localhost:8998`).
-   `TRINO_URL`: The URL for the Trino coordinator (e.g., `http://localhost:8080`).

## API Documentation

The Go application provides the following core components in the `pkg/hudi` package:

-   `Client`: A client for interacting with the Livy and Trino REST APIs.
-   `Writer`: Handles batch upserts to Hudi tables.
-   `Reader`: Performs incremental queries on Hudi tables.
-   `CompactionScheduler`: Schedules and runs compaction jobs for MoR tables.
-   `Reconciler`: Compares and reconciles data between two tables.

### Example Usage

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    "adapter/pkg/hudi"
)

func main() {
    ctx := context.Background()

    // Initialize client
    client := hudi.NewClient(
        "http://localhost:8998",  // Livy
        "http://localhost:8080",  // Trino
    )

    // Example: Batch Upsert
    writer := hudi.NewWriter(client)
    writer.Initialize(ctx)
    defer writer.Close(ctx)

    products := []hudi.Product{
        {ID: 1, Name: "Widget", Category: "Tools", Price: 19.99, UpdatedAt: time.Now()},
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
        log.Fatal(err)
    }
    fmt.Printf("Upsert successful, commit time: %s\n", result.CommitTime)
}
```

## Troubleshooting

-   **Port Conflicts**: Ensure that the ports for the Go application (default: 8081), Livy (8998), Trino (8080), and other services are not already in use.
-   **Docker Network**: All services must be on the same `hudi-network` for them to communicate.
-   **Livy Session**: If you see errors related to session creation, check the Livy and Spark master logs for more details.

## Performance Tuning

-   **Spark Executors**: Adjust the number of Spark workers and their memory/core allocation in `docker-compose.yaml` to match your workload.
-   **Trino Workers**: Scale the number of Trino workers to improve query performance.
-   **Compaction**: Tune the compaction interval and business hours in the `CompactionScheduler` to balance write performance and read freshness.
