package spark

import (
	"adapter/internal/config"
	"bufio"
	"fmt"
	"os/exec"
	"strings"
)

// Storage struct is duplicated here to avoid dependency cycle
type Storage struct {
	Endpoint  string `envconfig:"STORAGE_ENDPOINT"`
	AccessKey string `envconfig:"STORAGE_ACCESS_KEY"`
	SecretKey string `envconfig:"STORAGE_SECRET_KEY"`
}

type SparkSubmitter struct {
	MasterURL  string
	JobPath    string
	StorageCfg Storage
}

func NewSparkSubmitter(cfg *config.Config) *SparkSubmitter {
	return &SparkSubmitter{
		MasterURL: "spark://spark-master:7077",
		JobPath:   "/opt/bitnami/spark/jobs/main.py",
		StorageCfg: Storage{
			Endpoint:  cfg.Storage.Endpoint,
			AccessKey: cfg.Storage.AccessKey,
			SecretKey: cfg.Storage.SecretKey,
		},
	}
}

func (s *SparkSubmitter) SubmitJob(filePath string) error {
	// Take the base name of the file from the full path
	// e.g., from "./shared-data/ondc/..." we get "ondc/..."
	fileName := strings.TrimPrefix(filePath, "./shared-data/")
	containerFilePath := fmt.Sprintf("/shared-data/%s", fileName)
	// The endpoint for spark-submit must use the internal service name and port
	s3Endpoint := "http://minio:9000"
	cmd := exec.Command(
		"docker", "exec", "spark-master",
		"/opt/bitnami/spark/bin/spark-submit",
		"--master", s.MasterURL,
		"--jars", "/opt/bitnami/spark/jars/hudi/hudi-spark3.5-bundle_2.12-0.15.0.jar",
		"--conf", "spark.serializer=org.apache.spark.serializer.KryoSerializer",
		"--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog",
		"--conf", "spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
		"--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
		"--conf", fmt.Sprintf("spark.hadoop.fs.s3a.endpoint=%s", s3Endpoint),
		"--conf", fmt.Sprintf("spark.hadoop.fs.s3a.access.key=%s", s.StorageCfg.AccessKey),
		"--conf", fmt.Sprintf("spark.hadoop.fs.s3a.secret.key=%s", s.StorageCfg.SecretKey),
		"--conf", "spark.hadoop.fs.s3a.path.style.access=true",
		"--conf", fmt.Sprintf("spark.driver.extraJavaOptions=-Dcom.amazonaws.services.s3.enableV4=true -Dcom.amazonaws.services.s3.enforceV4=true -Dcom.amazonaws.services.s3.endpoint=%s", s3Endpoint),
		"--conf", fmt.Sprintf("spark.executor.extraJavaOptions=-Dcom.amazonaws.services.s3.enableV4=true -Dcom.amazonaws.services.s3.enforceV4=true -Dcom.amazonaws.services.s3.endpoint=%s", s3Endpoint),
		s.JobPath,
		containerFilePath,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("failed to get stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return fmt.Errorf("failed to get stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("failed to start spark job: %w", err)
	}

	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			fmt.Printf("[Spark stdout]: %s\n", scanner.Text())
		}
	}()

	go func() {
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			fmt.Printf("[Spark stderr]: %s\n", scanner.Text())
		}
	}()

	if err := cmd.Wait(); err != nil {
		return fmt.Errorf("spark job failed with error: %w", err)
	}
	fmt.Println("Spark job completed successfully.")
	return nil
}
