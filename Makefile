.PHONY: pipeline ingest load-raw transform serve clean db-up db-down help

.DEFAULT_GOAL := help

pipeline: ingest load-raw transform serve

ingest:
	@echo "=== Stage 1: Ingesting data ==="
	docker compose build ingest-taxi-data ingest-taxi-zone-lookup
	docker compose up --abort-on-container-exit ingest-taxi-data ingest-taxi-zone-lookup

load-raw:
	@echo "=== Stage 2: Loading raw data ==="
	docker compose build load-raw-trip-data load-raw-taxi-zone-lookup
	docker compose up --abort-on-container-exit load-raw-trip-data load-raw-taxi-zone-lookup

transform:
	@echo "=== Stage 3: Building dimensional model ==="
	docker compose build build-dimensional-model
	docker compose up --abort-on-container-exit build-dimensional-model

serve:
	@echo "=== Stage 4: Loading into YugabyteDB ==="
	docker compose up -d --wait yugabytedb
	@echo "YugabyteDB is ready!"
	docker compose build load-yugabytedb
	docker compose up --abort-on-container-exit load-yugabytedb

db-up:
	docker compose up -d yugabytedb

db-down:
	docker compose down yugabytedb

clean:
	@echo "Stopping all containers..."
	docker compose down -v
	@echo "Removing data directories..."
	rm -rf data/landing data/raw data/dimensional
	@echo "Cleanup complete!"

clean-docker:
	docker compose down -v
	docker compose rm -f

help:
	@echo "NYC Taxi Pipeline - Available Commands"
	@echo ""
	@echo "Usage: make [target]"
	@echo ""
	@echo "Pipeline:"
	@echo "  pipeline    Run the complete pipeline end-to-end"
	@echo ""
	@echo "Individual Stages:"
	@echo "  ingest      Stage 1: Ingest data from external sources"
	@echo "  load-raw    Stage 2: Load raw data into parquet format"
	@echo "  transform   Stage 3: Build dimensional model"
	@echo "  serve       Stage 4: Load data into YugabyteDB"
	@echo ""
	@echo "Database:"
	@echo "  db-up       Start YugabyteDB in the background"
	@echo "  db-down     Stop YugabyteDB"
	@echo ""
	@echo "Cleanup:"
	@echo "  clean         Clean Docker resources and data directories"
	@echo "  clean-docker  Clean only Docker resources (keep data)"
	@echo ""
	@echo "Help:"
	@echo "  help        Show this help message"
