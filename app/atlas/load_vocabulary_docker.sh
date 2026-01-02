#!/bin/bash
# Script to load OMOP vocabulary data into atlas_db using Docker
# This version doesn't require psql to be installed on the host

set -e

VOCAB_DIR="./vocabulary_files"
DB_CONTAINER="atlas_db"
DB_USER="atlas_user"
DB_NAME="ohdsi"
VOCAB_SCHEMA="vocabulary"

echo "=========================================="
echo "OMOP Vocabulary Loading Script (Docker)"
echo "=========================================="
echo ""

# Check if vocabulary files exist
if [ ! -d "$VOCAB_DIR" ] || [ -z "$(ls -A $VOCAB_DIR/*.csv 2>/dev/null)" ]; then
  echo "Error: No .csv vocabulary files found in $VOCAB_DIR."
  exit 1
fi

echo "Found vocabulary files in $VOCAB_DIR"
echo ""

# Wait for the database to be ready
echo "Checking if $DB_CONTAINER is ready..."
if ! docker exec $DB_CONTAINER pg_isready -U $DB_USER -d $DB_NAME -t 0 > /dev/null 2>&1; then
  echo "Error: $DB_CONTAINER is not ready or not running."
  echo "Please start services with: docker compose up -d"
  exit 1
fi
echo "✓ Database is ready"
echo ""

# List of vocabulary tables in order (dependencies matter)
VOCAB_FILES=(
  "VOCABULARY"
  "DOMAIN"
  "CONCEPT_CLASS"
  "RELATIONSHIP"
  "CONCEPT"
  "CONCEPT_RELATIONSHIP"
  "CONCEPT_ANCESTOR"
  "CONCEPT_SYNONYM"
  "DRUG_STRENGTH"
)

echo "Loading vocabulary files..."
echo "This will take 10-20 minutes depending on your system."
echo ""

for FILENAME in "${VOCAB_FILES[@]}"; do
  FILEPATH="$VOCAB_DIR/${FILENAME}.csv"
  TABLE_NAME=$(echo "$FILENAME" | tr '[:upper:]' '[:lower:]')
  
  if [ ! -f "$FILEPATH" ]; then
    echo "⚠ Warning: $FILEPATH not found, skipping..."
    continue
  fi
  
  FILE_SIZE=$(du -h "$FILEPATH" | cut -f1)
  echo "Loading ${FILENAME}.csv (${FILE_SIZE})..."
  
  # Copy file into container
  docker cp "$FILEPATH" "$DB_CONTAINER:/tmp/${FILENAME}.csv"
  
  # Load using COPY command
  docker exec $DB_CONTAINER psql -U $DB_USER -d $DB_NAME -c \
    "COPY $VOCAB_SCHEMA.$TABLE_NAME FROM '/tmp/${FILENAME}.csv' WITH (FORMAT CSV, HEADER TRUE, DELIMITER E'\t', QUOTE E'\b');" \
    > /dev/null 2>&1
  
  if [ $? -eq 0 ]; then
    # Get row count
    ROW_COUNT=$(docker exec $DB_CONTAINER psql -U $DB_USER -d $DB_NAME -t -c \
      "SELECT COUNT(*) FROM $VOCAB_SCHEMA.$TABLE_NAME;")
    echo "  ✓ Loaded $(echo $ROW_COUNT | xargs) rows"
  else
    echo "  ✗ Error loading $FILENAME"
    exit 1
  fi
  
  # Clean up temp file
  docker exec $DB_CONTAINER rm "/tmp/${FILENAME}.csv"
  echo ""
done

echo "=========================================="
echo "Vocabulary Loading Complete!"
echo "=========================================="
echo ""

# Get summary statistics
echo "Vocabulary Statistics:"
docker exec $DB_CONTAINER psql -U $DB_USER -d $DB_NAME <<'SQL'
SELECT 
  'CONCEPT' as table_name, 
  COUNT(*)::text || ' concepts' as count 
FROM vocabulary.concept
UNION ALL
SELECT 
  'VOCABULARY', 
  COUNT(*)::text || ' vocabularies' 
FROM vocabulary.vocabulary
UNION ALL
SELECT 
  'CONCEPT_RELATIONSHIP', 
  COUNT(*)::text || ' relationships' 
FROM vocabulary.concept_relationship
UNION ALL
SELECT 
  'CONCEPT_ANCESTOR', 
  COUNT(*)::text || ' ancestor links' 
FROM vocabulary.concept_ancestor;
SQL

echo ""
echo "Next steps:"
echo "  1. Refresh ATLAS in your browser: http://localhost:8010/atlas/"
echo "  2. Try searching for concepts like 'diabetes' or 'hypertension'"
echo "  3. The search feature should now be accessible!"
echo ""

