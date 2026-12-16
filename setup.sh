#!/usr/bin/env bash
# Run once inside the Codespace: ./setup.sh
set -e
mkdir -p data
chmod -R 777 data dags   # Airflow container runs as uid 50000
docker compose up -d
echo
echo "Starting... Airflow takes ~2-3 min on first boot."
echo "Open the PORTS tab: 8080 Airflow (admin/admin), 8081 Kafka UI, 8501 Dashboard"
