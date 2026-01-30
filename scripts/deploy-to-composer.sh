#!/bin/bash

set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

if [[ -z "${DAG_BUCKET:-}" ]]; then
    echo -e "${RED}ERROR: DAG_BUCKET environment variable is not set${NC}"
    exit 1
fi

if [[ -z "${ENVIRONMENT:-}" ]]; then
    echo -e "${RED}ERROR: ENVIRONMENT environment variable is not set${NC}"
    exit 1
fi

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Deploying to Cloud Composer${NC}"
echo -e "${GREEN}========================================${NC}"
echo "Environment: ${ENVIRONMENT}"
echo "DAG Bucket: ${DAG_BUCKET}"
echo ""

JOBS=(
    "ingest_taxi_data"
    "ingest_taxi_zone_lookup"
    "load_raw_trip_data"
    "load_raw_taxi_zone_lookup"
    "build_dimensional_model"
    "load_yugabytedb"
)

echo -e "${YELLOW}Deploying common module...${NC}"

gsutil -m cp \
    jobs/common/__init__.py \
    jobs/common/storage_config.py \
    "${DAG_BUCKET}/jobs/common/"

echo -e "${GREEN}✓ Common module deployed${NC}"
echo ""

echo -e "${YELLOW}Deploying job files...${NC}"

for JOB in "${JOBS[@]}"; do
    JOB_FILE="jobs/${JOB}/${JOB}.py"
    
    if [[ -f "${JOB_FILE}" ]]; then
        echo "  Uploading ${JOB}..."
        gsutil cp "${JOB_FILE}" "${DAG_BUCKET}/jobs/${JOB}/${JOB}.py"
        echo -e "  ${GREEN}✓ ${JOB} deployed${NC}"
    else
        echo -e "  ${RED}✗ ${JOB_FILE} not found, skipping${NC}"
    fi
done

echo ""

echo -e "${YELLOW}Deploying DAG configuration...${NC}"

gsutil -m cp \
    dags/config/__init__.py \
    dags/config/pipeline_config.py \
    "${DAG_BUCKET}/config/"

echo -e "${GREEN}✓ DAG configuration deployed${NC}"
echo ""

echo -e "${YELLOW}Deploying DAG files...${NC}"

for DAG_FILE in dags/*.py; do
    if [[ -f "${DAG_FILE}" ]]; then
        FILENAME=$(basename "${DAG_FILE}")
        echo "  Uploading ${FILENAME}..."
        gsutil cp "${DAG_FILE}" "${DAG_BUCKET}/${FILENAME}"
        echo -e "  ${GREEN}✓ ${FILENAME} deployed${NC}"
    fi
done

echo ""

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Deployment Complete!${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""
echo "Deployed to: ${DAG_BUCKET}"
echo ""
echo "Structure:"
echo "  ${DAG_BUCKET}/"
echo "  ├── nyc_taxi_pipeline.py"
echo "  ├── config/"
echo "  │   ├── __init__.py"
echo "  │   └── pipeline_config.py"
echo "  └── jobs/"
echo "      ├── common/"
echo "      │   ├── __init__.py"
echo "      │   └── storage_config.py"
for JOB in "${JOBS[@]}"; do
    echo "      ├── ${JOB}/"
    echo "      │   └── ${JOB}.py"
done
echo ""
echo -e "${GREEN}Done!${NC}"
