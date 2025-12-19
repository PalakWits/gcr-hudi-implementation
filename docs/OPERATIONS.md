# Operational Runbook

This document provides instructions for operating and maintaining the Hudi data pipeline.

## Starting and Stopping Services

-   **Start all services**: `docker-compose up -d`
-   **Stop all services**: `docker-compose down`
-   **View logs**: `docker-compose logs -f <service_name>` (e.g., `spark-master`, `trino-coordinator`)

## Monitoring

-   **Prometheus**: http://localhost:9090
-   **Grafana**: http://localhost:3000 (login: admin/admin)
-   **Spark UI**: http://localhost:8081
-   **Livy UI**: http://localhost:8998
-   **Trino UI**: http://localhost:8080

## Common Issues and Solutions

-   **Issue**: Livy session fails to start.
    -   **Solution**: Check the Spark master logs for errors. Ensure the Hudi JARs are correctly mounted in the `livy` and `spark-master` containers.

-   **Issue**: Trino queries are slow.
    -   **Solution**: Scale up the number of Trino workers in `docker-compose.yaml`. Ensure the Hudi tables are being compacted regularly.

-   **Issue**: MinIO connection errors.
    -   **Solution**: Verify that the S3A configuration in `spark-defaults.conf` and `hudi.properties` is correct and that the MinIO container is healthy.

## Scaling

-   **Spark**: Increase the number of `spark-worker` services in `docker-compose.yaml`. Adjust the `SPARK_WORKER_MEMORY` and `SPARK_WORKER_CORES` environment variables as needed.
-   **Trino**: Increase the number of `trino-worker` services.

## Backup and Recovery

-   **MinIO**: The data in MinIO is stored in a Docker volume (`minio-data`). Back up this volume to a safe location.
-   **PostgreSQL (Hive Metastore)**: The metastore data is in the `postgres-data` volume. Back up this volume regularly.
-   To restore, stop the services, replace the volume contents with the backup, and restart the services.
