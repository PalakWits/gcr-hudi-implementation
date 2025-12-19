package di

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"

	"adapter/internal/config"
	db "adapter/internal/shared/database"
	logger "adapter/internal/shared/log"
	"adapter/internal/shared/tracing"
)

type Container struct {
	TracerProvider trace.TracerProvider
	Config         *config.Config
	DB             *gorm.DB
}

func (c *Container) Shutdown(ctx context.Context) error {
	logger.Info(ctx, "Shutting down container resources...")

	if c.DB != nil {
		if err := db.Close(); err != nil {
			logger.Error(ctx, err, "Failed to close database connection")
		}
	}

	logger.Info(ctx, "Container shutdown complete")
	return nil
}

func InitContainer() (*Container, error) {
	cfg, err := config.LoadConfig()
	ctx := context.Background()
	if err != nil {
		logger.Fatal(ctx, fmt.Errorf("failed to load config: %w", err), "Configuration error")
	}

	database, err := db.Init(cfg.DatabaseURL)
	if err != nil {
		logger.Fatal(ctx, fmt.Errorf("failed to initialize database: %w", err), "Database initialization error")
		return nil, fmt.Errorf("failed to initialize database: %w", err)
	}

	// Run database migrations using golang-migrate only
	logger.Info(ctx, "Running database migrations...")
	if err := MigrateDB(database); err != nil {
		logger.Fatal(ctx, err, "Failed to run database migrations")
		return nil, fmt.Errorf("failed to run database migrations: %w", err)
	}
	logger.Info(ctx, "Database migrations completed successfully")

	tp, err := tracing.InitTracer(ctx, cfg.OtelURL, cfg.OtelService)
	if err != nil {
		logger.Error(ctx, fmt.Errorf("failed to initialize tracer: %w", err), "Tracing initialization error")
	}

	return &Container{
		TracerProvider: tp,
		Config:         cfg,
		DB:             database,
	}, err
}
