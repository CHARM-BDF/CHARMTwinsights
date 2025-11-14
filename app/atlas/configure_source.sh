#!/bin/bash

# WebAPI Source Configuration Script
# This script registers the OMOP CDM data source with WebAPI
# Run this script after loading vocabulary data

set -e  # Exit on error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
DB_HOST="localhost"
DB_PORT="5433"
DB_NAME="ohdsi"
DB_USER="atlas_user"

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}WebAPI Source Configuration Script${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Test database connection
echo "Testing database connection..."
export PGPASSWORD="atlas_password"
if ! psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -c "SELECT 1;" > /dev/null 2>&1; then
    echo -e "${RED}Error: Cannot connect to database.${NC}"
    echo "Please ensure the ATLAS services are running: docker compose up -d"
    exit 1
fi
echo -e "${GREEN}Database connection successful!${NC}"
echo ""

# Check if WebAPI schema exists
echo "Checking WebAPI schema..."
WEBAPI_EXISTS=$(psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -t -c \
    "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = 'webapi';")

if [ "$(echo $WEBAPI_EXISTS | xargs)" -eq 0 ]; then
    echo -e "${RED}Error: WebAPI schema does not exist.${NC}"
    echo "Please wait for WebAPI to initialize, then run this script again."
    echo "You can check WebAPI status at: http://localhost:8007/WebAPI/info"
    exit 1
fi
echo -e "${GREEN}WebAPI schema found!${NC}"
echo ""

# Check if source table exists
echo "Checking WebAPI source tables..."
SOURCE_TABLE_EXISTS=$(psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -t -c \
    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'webapi' AND table_name = 'source';")

if [ "$(echo $SOURCE_TABLE_EXISTS | xargs)" -eq 0 ]; then
    echo -e "${RED}Error: WebAPI source table does not exist.${NC}"
    echo "Please wait for WebAPI to fully initialize (may take 2-3 minutes after startup)."
    echo "You can check WebAPI status at: http://localhost:8007/WebAPI/info"
    exit 1
fi
echo -e "${GREEN}WebAPI source tables found!${NC}"
echo ""

# Check if vocabulary is loaded
echo "Verifying vocabulary data..."
CONCEPT_COUNT=$(psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -t -c \
    "SELECT COUNT(*) FROM vocabulary.concept;")

if [ "$(echo $CONCEPT_COUNT | xargs)" -eq 0 ]; then
    echo -e "${YELLOW}Warning: No vocabulary data found.${NC}"
    echo "Please run load_vocabulary.sh first to load vocabulary data."
    read -p "Continue anyway? (yes/no): " -r
    if [[ ! $REPLY =~ ^[Yy][Ee][Ss]$ ]]; then
        echo "Configuration cancelled."
        exit 0
    fi
else
    echo -e "${GREEN}Vocabulary data found: $(echo $CONCEPT_COUNT | xargs) concepts${NC}"
fi
echo ""

# Check if source already exists
echo "Checking for existing source configuration..."
EXISTING_SOURCE=$(psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -t -c \
    "SELECT COUNT(*) FROM webapi.source WHERE source_key = 'SYNTHEA_OMOP';")

if [ "$(echo $EXISTING_SOURCE | xargs)" -gt 0 ]; then
    echo -e "${YELLOW}Warning: Source 'SYNTHEA_OMOP' already exists.${NC}"
    read -p "Delete and recreate? (yes/no): " -r
    if [[ $REPLY =~ ^[Yy][Ee][Ss]$ ]]; then
        echo "Deleting existing source..."
        psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" <<EOF
DELETE FROM webapi.source_daimon WHERE source_id IN (SELECT source_id FROM webapi.source WHERE source_key = 'SYNTHEA_OMOP');
DELETE FROM webapi.source WHERE source_key = 'SYNTHEA_OMOP';
EOF
        echo -e "${GREEN}Existing source deleted.${NC}"
    else
        echo "Configuration cancelled."
        exit 0
    fi
fi
echo ""

# Configure source
echo "Configuring OMOP CDM data source in WebAPI..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" <<EOF

-- Insert source
INSERT INTO webapi.source (
    source_id,
    source_name,
    source_key,
    source_connection,
    source_dialect,
    username,
    password
)
VALUES (
    1,
    'Synthea OMOP CDM 5.3',
    'SYNTHEA_OMOP',
    'jdbc:postgresql://atlas_db:5432/ohdsi',
    'postgresql',
    'atlas_user',
    'atlas_password'
);

-- Insert CDM daimon (daimon_type = 0)
INSERT INTO webapi.source_daimon (
    source_daimon_id,
    source_id,
    daimon_type,
    table_qualifier,
    priority
)
VALUES (
    1,
    1,
    0,
    'cdm_schema',
    2
);

-- Insert Vocabulary daimon (daimon_type = 1)
INSERT INTO webapi.source_daimon (
    source_daimon_id,
    source_id,
    daimon_type,
    table_qualifier,
    priority
)
VALUES (
    2,
    1,
    1,
    'vocabulary',
    2
);

-- Insert Results daimon (daimon_type = 2)
INSERT INTO webapi.source_daimon (
    source_daimon_id,
    source_id,
    daimon_type,
    table_qualifier,
    priority
)
VALUES (
    3,
    1,
    2,
    'results',
    2
);

-- Insert Evidence daimon (daimon_type = 3) - optional
INSERT INTO webapi.source_daimon (
    source_daimon_id,
    source_id,
    daimon_type,
    table_qualifier,
    priority
)
VALUES (
    4,
    1,
    3,
    'results',
    2
);

-- Insert Temp daimon (daimon_type = 5)
INSERT INTO webapi.source_daimon (
    source_daimon_id,
    source_id,
    daimon_type,
    table_qualifier,
    priority
)
VALUES (
    5,
    1,
    5,
    'temp',
    2
);

EOF

echo ""
echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Source configuration complete!${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Verify configuration
echo "Verifying configuration..."
SOURCE_NAME=$(psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -t -c \
    "SELECT source_name FROM webapi.source WHERE source_key = 'SYNTHEA_OMOP';")
echo "  Source configured: $(echo $SOURCE_NAME | xargs)"

DAIMON_COUNT=$(psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -t -c \
    "SELECT COUNT(*) FROM webapi.source_daimon WHERE source_id = 1;")
echo "  Daimons configured: $(echo $DAIMON_COUNT | xargs)"

echo ""
echo "Configuration summary:"
echo "  - Source Name: Synthea OMOP CDM 5.3"
echo "  - Source Key: SYNTHEA_OMOP"
echo "  - CDM Schema: cdm_schema"
echo "  - Vocabulary Schema: vocabulary"
echo "  - Results Schema: results"
echo "  - Temp Schema: temp"
echo ""
echo "Next steps:"
echo "  1. Access ATLAS at http://localhost:8006/atlas/"
echo "  2. Navigate to 'Data Sources' to verify the source is available"
echo "  3. Start exploring vocabularies and creating concept sets!"
echo ""
echo "Note: It may take a minute for WebAPI to refresh its cache."
echo "      If the source doesn't appear immediately, wait a moment and refresh."
echo ""

