#!/bin/bash

# OMOP Vocabulary Loading Script
# This script loads OMOP vocabulary CSV files into the ATLAS PostgreSQL database
# Run this script after starting the ATLAS services and placing vocabulary files in vocabulary_files/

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
DB_SCHEMA="vocabulary"
VOCAB_DIR="./vocabulary_files"

echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}OMOP Vocabulary Loading Script${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Check if vocabulary directory exists
if [ ! -d "$VOCAB_DIR" ]; then
    echo -e "${RED}Error: Vocabulary directory not found: $VOCAB_DIR${NC}"
    echo "Please create the directory and place your vocabulary files there."
    exit 1
fi

# Required vocabulary files
REQUIRED_FILES=(
    "CONCEPT.csv"
    "VOCABULARY.csv"
    "DOMAIN.csv"
    "CONCEPT_CLASS.csv"
    "CONCEPT_RELATIONSHIP.csv"
    "RELATIONSHIP.csv"
    "CONCEPT_SYNONYM.csv"
    "CONCEPT_ANCESTOR.csv"
    "SOURCE_TO_CONCEPT_MAP.csv"
    "DRUG_STRENGTH.csv"
)

# Check for required files
echo "Checking for required vocabulary files..."
MISSING_FILES=0
for file in "${REQUIRED_FILES[@]}"; do
    if [ ! -f "$VOCAB_DIR/$file" ]; then
        echo -e "${RED}  ✗ Missing: $file${NC}"
        MISSING_FILES=$((MISSING_FILES + 1))
    else
        echo -e "${GREEN}  ✓ Found: $file${NC}"
    fi
done

if [ $MISSING_FILES -gt 0 ]; then
    echo ""
    echo -e "${RED}Error: $MISSING_FILES required vocabulary file(s) missing.${NC}"
    echo ""
    echo "Please download vocabulary files from ATHENA: https://athena.ohdsi.org/"
    echo "And place them in: $VOCAB_DIR"
    exit 1
fi

echo ""
echo -e "${GREEN}All required vocabulary files found!${NC}"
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

# Warning before loading
echo -e "${YELLOW}WARNING: This will load vocabulary data into the database.${NC}"
echo -e "${YELLOW}If vocabulary data already exists, this may cause duplicates or errors.${NC}"
echo ""
read -p "Continue with vocabulary loading? (yes/no): " -r
echo
if [[ ! $REPLY =~ ^[Yy][Ee][Ss]$ ]]; then
    echo "Vocabulary loading cancelled."
    exit 0
fi

# Truncate existing vocabulary tables
echo "Truncating existing vocabulary tables..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" <<EOF
TRUNCATE TABLE $DB_SCHEMA.concept CASCADE;
TRUNCATE TABLE $DB_SCHEMA.vocabulary CASCADE;
TRUNCATE TABLE $DB_SCHEMA.domain CASCADE;
TRUNCATE TABLE $DB_SCHEMA.concept_class CASCADE;
TRUNCATE TABLE $DB_SCHEMA.concept_relationship CASCADE;
TRUNCATE TABLE $DB_SCHEMA.relationship CASCADE;
TRUNCATE TABLE $DB_SCHEMA.concept_synonym CASCADE;
TRUNCATE TABLE $DB_SCHEMA.concept_ancestor CASCADE;
TRUNCATE TABLE $DB_SCHEMA.source_to_concept_map CASCADE;
TRUNCATE TABLE $DB_SCHEMA.drug_strength CASCADE;
EOF

echo -e "${GREEN}Vocabulary tables truncated.${NC}"
echo ""

# Load vocabulary files
echo "Loading vocabulary files..."

echo "  Loading CONCEPT.csv..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
    -c "\COPY $DB_SCHEMA.concept FROM '$VOCAB_DIR/CONCEPT.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

echo "  Loading VOCABULARY.csv..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
    -c "\COPY $DB_SCHEMA.vocabulary FROM '$VOCAB_DIR/VOCABULARY.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

echo "  Loading DOMAIN.csv..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
    -c "\COPY $DB_SCHEMA.domain FROM '$VOCAB_DIR/DOMAIN.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

echo "  Loading CONCEPT_CLASS.csv..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
    -c "\COPY $DB_SCHEMA.concept_class FROM '$VOCAB_DIR/CONCEPT_CLASS.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

echo "  Loading CONCEPT_RELATIONSHIP.csv (this may take a while)..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
    -c "\COPY $DB_SCHEMA.concept_relationship FROM '$VOCAB_DIR/CONCEPT_RELATIONSHIP.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

echo "  Loading RELATIONSHIP.csv..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
    -c "\COPY $DB_SCHEMA.relationship FROM '$VOCAB_DIR/RELATIONSHIP.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

echo "  Loading CONCEPT_SYNONYM.csv..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
    -c "\COPY $DB_SCHEMA.concept_synonym FROM '$VOCAB_DIR/CONCEPT_SYNONYM.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

echo "  Loading CONCEPT_ANCESTOR.csv (this may take a while)..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
    -c "\COPY $DB_SCHEMA.concept_ancestor FROM '$VOCAB_DIR/CONCEPT_ANCESTOR.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

echo "  Loading SOURCE_TO_CONCEPT_MAP.csv..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
    -c "\COPY $DB_SCHEMA.source_to_concept_map FROM '$VOCAB_DIR/SOURCE_TO_CONCEPT_MAP.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

echo "  Loading DRUG_STRENGTH.csv..."
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
    -c "\COPY $DB_SCHEMA.drug_strength FROM '$VOCAB_DIR/DRUG_STRENGTH.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

echo ""
echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}Vocabulary loading complete!${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""

# Verify loaded data
echo "Verifying loaded data..."
CONCEPT_COUNT=$(psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -t -c "SELECT COUNT(*) FROM $DB_SCHEMA.concept;")
echo "  Concepts loaded: $(echo $CONCEPT_COUNT | xargs)"

VOCAB_COUNT=$(psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -t -c "SELECT COUNT(*) FROM $DB_SCHEMA.vocabulary;")
echo "  Vocabularies loaded: $(echo $VOCAB_COUNT | xargs)"

echo ""
echo "Next steps:"
echo "  1. Run the configure_source.sh script to register the data source with WebAPI"
echo "  2. Access ATLAS at http://localhost:8006"
echo ""

