# GEMINI.md - Project Overview

This document provides a comprehensive overview of the `adapter` project, its architecture, and instructions for building, running, and developing within this codebase.

## Project Overview

This project is a Go-based backend service named `adapter`. It is built using the [Fiber](https://gofiber.io/) web framework. The application appears to be designed to manage users and their API keys, as evidenced by the database schema.

The service is configured to run on port 8080 and connects to a PostgreSQL database. It also includes support for distributed tracing with OpenTelemetry.

The broader development environment, as defined in `docker-compose.yaml`, includes a wide array of data engineering tools such as MinIO, Apache Hive, Apache Spark, Trino, Prometheus, and Grafana. This suggests that the `adapter` service may function as a component in a larger data processing pipeline or data-intensive application.

## Building and Running

The project can be built and run using either Docker or local Go commands.

### With Docker

The provided `Dockerfile` can be used to build a container image for the application.

**Build the image:**

```bash
docker build -t adapter .
```

**Run the container:**

```bash
docker run -p 8080:8080 -e DATABASE_URL="your-database-url" adapter
```

### Locally

To run the application locally, you will need to have Go installed.

**Install dependencies:**

```bash
go mod tidy
```

**Run the application:**

```bash
go run cmd/main.go
```

**Note:** When running locally, you will need to provide the required environment variables. You can create a `.env` file based on `.env.example` to manage your local configuration.

### Running the Full Environment

The `docker-compose.yaml` file will set up the entire data engineering stack.

```bash
docker-compose up -d
```

**Note:** The `adapter` service itself is not defined in the `docker-compose.yaml` file and must be run separately.

## Development Conventions

*   **Configuration:** Application configuration is managed through environment variables, loaded via `godotenv` and `envconfig`.
*   **Database Migrations:** Database schema changes are managed with `golang-migrate`. Migration files are located in `internal/config/di/migrations`.
*   **Dependency Injection:** The project uses a dependency injection container to manage application components. See `internal/config/di/container.go`.
*   **Logging:** The application uses the `zerolog` library for structured logging.
*   **Error Handling:** A custom error handler is configured in the Fiber application.
*   **Middleware:** The application uses middleware for request ID, logging, and recovery.

## Key Files

*   `cmd/main.go`: The main entry point for the application.
*   `go.mod`: Defines the project's Go module and dependencies.
*   `Dockerfile`: Instructions for building the application's Docker image.
*   `docker-compose.yaml`: Defines the services for the development and production environments.
*   `internal/config/config.go`: Loads and manages the application's configuration.
*   `internal/handlers/routes.go`: Defines the application's API routes (currently a placeholder).
*   `internal/config/di/migrations/001_create_users_table.up.sql`: The database migration for the `users` table.
