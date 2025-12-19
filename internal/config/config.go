package config

import (
	"fmt"
	"log"
	"os"
	"time"

	"github.com/joho/godotenv"
	"github.com/kelseyhightower/envconfig"
)

type Config struct {
	DatabaseURL string `envconfig:"DATABASE_URL" required:"true"`
	Port        string `envconfig:"PORT" default:"8081"`
	LogLevel    string `envconfig:"LOG_LEVEL" default:"info"`
	OtelURL     string `envconfig:"OTEL_URL"`
	OtelService string `envconfig:"OTEL_SERVICE_NAME" default:"adapter-golang-backend"`

	Trino struct {
		URL     string `envconfig:"TRINO_URL" default:"http://localhost:8080"`
		User    string `envconfig:"TRINO_USER" default:"admin"`
		Catalog string `envconfig:"TRINO_CATALOG" default:"hudi"`
		Schema  string `envconfig:"TRINO_SCHEMA" default:"default"`
	}
	Hudi struct {
		DefaultTableType   string        `envconfig:"HUDI_DEFAULT_TABLE_TYPE" default:"MERGE_ON_READ"`
		CompactionInterval time.Duration `envconfig:"HUDI_COMPACTION_INTERVAL" default:"10m"`
		BusinessHours      struct {
			Start int `envconfig:"HUDI_BUSINESS_HOURS_START" default:"9"`
			End   int `envconfig:"HUDI_BUSINESS_HOURS_END" default:"18"`
		}
	}
	Storage struct {
		Endpoint  string `envconfig:"STORAGE_ENDPOINT" default:"localhost:9002"`
		AccessKey string `envconfig:"STORAGE_ACCESS_KEY" default:"minioadmin"`
		SecretKey string `envconfig:"STORAGE_SECRET_KEY" default:"minioadmin"`
		Buckets   struct {
			MoR       string `envconfig:"STORAGE_BUCKET_MOR" default:"hudi-mor"`
			CoW       string `envconfig:"STORAGE_BUCKET_COW" default:"hudi-cow"`
			Warehouse string `envconfig:"STORAGE_BUCKET_WAREHOUSE" default:"warehouse"`
		}
	}
	Kafka struct {
		BootstrapServers string `envconfig:"KAFKA_BOOTSTRAP_SERVERS" default:"localhost:9092"`
		Topic            string `envconfig:"KAFKA_TOPIC" default:"ondc.on_search.pointer"`
	}
	ProducerStorage struct {
		Endpoint  string `envconfig:"PRODUCER_STORAGE_ENDPOINT" default:"localhost:9000"`
		AccessKey string `envconfig:"PRODUCER_STORAGE_ACCESS_KEY" default:"admin"`
		SecretKey string `envconfig:"PRODUCER_STORAGE_SECRET_KEY" default:"admin123456"`
	}
}

func LoadConfig() (*Config, error) {
	err := godotenv.Load()
	if err != nil {
		fmt.Printf("Warning: error loading .env file: %v\n", err)
	} else {
		log.Println("Loaded .env file successfully.")
	}

	log.Printf("Environment variables before envconfig.Process: %v", os.Environ())

	config := &Config{}

	err = envconfig.Process("", config)
	if err != nil {
		return nil, fmt.Errorf("error processing envconfig: %w", err)
	}

	log.Printf("Final Config after envconfig.Process: %+v", config)

	return config, nil
}
