# OHDSI ATLAS Integration

This directory contains the OHDSI ATLAS integration for CHARMTwinsights, providing a web-based platform for exploring OMOP Common Data Model (CDM) vocabularies and defining cohorts for observational research.

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Prerequisites](#prerequisites)
4. [Quick Start](#quick-start)
5. [Detailed Setup](#detailed-setup)
6. [Directory Structure](#directory-structure)
7. [Troubleshooting](#troubleshooting)
8. [Next Steps](#next-steps)

## Overview

ATLAS is a web-based tool developed by the OHDSI community for:
- Browsing and searching standardized vocabularies
- Creating concept sets for research
- Defining patient cohorts
- Designing and executing observational studies

This integration includes:
- **ATLAS Frontend** (port 8010): Web interface
- **WebAPI** (port 8007): RESTful API backend
- **PostgreSQL Database** (port 5433): OMOP CDM 5.3 database

## Architecture

```
┌─────────────┐
│   ATLAS     │ ← Web UI (localhost:8010)
│  Frontend   │
└──────┬──────┘
       │
       ↓
┌─────────────┐
│   WebAPI    │ ← REST API (localhost:8007)
└──────┬──────┘
       │
       ↓
┌─────────────┐
│  PostgreSQL │ ← OMOP CDM 5.3 (localhost:5433)
│  (atlas_db) │
└─────────────┘

Schemas:
  - cdm_schema: Clinical data (empty initially)
  - vocabulary: OMOP standardized vocabularies
  - results: Cohort definitions and results
  - temp: Temporary tables for cohort generation
  - webapi: WebAPI configuration and metadata
```

## Prerequisites

### 1. Download OMOP Vocabularies

ATLAS requires OMOP standardized vocabularies to function. These are **not** publicly available and must be downloaded from ATHENA.

**Steps:**
1. Visit [ATHENA Vocabulary Repository](https://athena.ohdsi.org/)
2. Create an account or log in
3. Select vocabularies (at minimum, download the default set which includes SNOMED, RxNorm, LOINC, etc.)
4. Download the vocabulary bundle (this may take time to prepare and download)
5. Extract the downloaded ZIP file

You should see CSV files like:
- `CONCEPT.csv`
- `VOCABULARY.csv`
- `DOMAIN.csv`
- `CONCEPT_CLASS.csv`
- `CONCEPT_RELATIONSHIP.csv`
- `RELATIONSHIP.csv`
- `CONCEPT_SYNONYM.csv`
- `CONCEPT_ANCESTOR.csv`
- `SOURCE_TO_CONCEPT_MAP.csv`
- `DRUG_STRENGTH.csv`

### 2. System Requirements

- Docker and Docker Compose
- ~10GB disk space for vocabulary data
- ~2GB RAM for ATLAS services
- PostgreSQL client tools (for running scripts)

## Quick Start

### 1. Start ATLAS Services

From the `app/` directory:

```bash
docker compose up -d
```

This will start all CHARMTwinsights services including ATLAS, WebAPI, and the ATLAS database.

**Note:** WebAPI takes 2-3 minutes to fully initialize. You can check its status:

```bash
curl http://localhost:8007/WebAPI/info
```

### 2. Place Vocabulary Files

Copy your downloaded OMOP vocabulary CSV files to:

```bash
cp /path/to/downloaded/vocabularies/*.csv ./atlas/vocabulary_files/
```

### 3. Load Vocabularies

Run the vocabulary loading script:

```bash
cd atlas
./load_vocabulary.sh
```

This script will:
- Verify all required vocabulary files are present
- Test database connectivity
- Load vocabularies into the database (~5-15 minutes depending on size)
- Verify the loaded data

### 4. Configure WebAPI Source

Register the OMOP CDM data source with WebAPI:

```bash
./configure_source.sh
```

This script will:
- Verify WebAPI is ready
- Create a data source named "Synthea OMOP CDM 5.3"
- Configure schema mappings
- Verify the configuration

### 5. Access ATLAS

Open your browser and navigate to:

```
http://localhost:8010/atlas/
```

You should see the ATLAS interface. Click on "Data Sources" in the left sidebar to verify your source is available.

**Note:** The `/atlas/` path is required to access the ATLAS frontend.

## Detailed Setup

### Understanding the Database Initialization

When `atlas_db` starts for the first time, PostgreSQL automatically runs the scripts in `init_scripts/`:

1. **01_create_schemas.sql**: Creates schemas for CDM, vocabulary, results, temp, and webapi
2. **02_omop_cdm_ddl.sql**: Creates all OMOP CDM 5.3 tables
3. **03_omop_cdm_indices.sql**: Adds indices for query performance
4. **04_omop_cdm_constraints.sql**: Adds primary keys and optionally foreign keys

These scripts only run once when the database is first created. If you need to reset the database:

```bash
# From app/ directory
docker compose down
rm -rf atlas/postgres_data/*
docker compose up -d
```

### Manual Vocabulary Loading

If you prefer not to use the script, you can manually load vocabularies:

```bash
export PGPASSWORD=atlas_password

# For each vocabulary file:
psql -h localhost -p 5433 -U atlas_user -d ohdsi \
  -c "\COPY vocabulary.concept FROM 'vocabulary_files/CONCEPT.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"

# Repeat for each file...
```

### Manual Source Configuration

If you prefer to manually configure the WebAPI source:

```bash
export PGPASSWORD=atlas_password
psql -h localhost -p 5433 -U atlas_user -d ohdsi

-- Then run the SQL from configure_source.sh
```

### Service Configuration

The ATLAS services are configured in `docker-compose.yml`:

**atlas_db:**
- Image: PostgreSQL 13
- Port: 5433 (host) → 5432 (container)
- Credentials: atlas_user / atlas_password
- Database: ohdsi
- Volumes: 
  - `./atlas/postgres_data` (persistent data)
  - `./atlas/init_scripts` (initialization, read-only)

**webapi:**
- Image: ohdsi/webapi:2.12.0
- Port: 8007 (host) → 8080 (container)
- Security: Disabled for local development
- Flyway: Automatically manages webapi schema
- URL: http://localhost:8007/WebAPI/

**atlas:**
- Image: ohdsi/atlas:2.12.0
- Port: 8010 (host) → 8080 (container)
- URL: http://localhost:8010/atlas/
- Configuration: Points to webapi service

## Directory Structure

```
atlas/
├── .gitignore                  # Excludes data directories from git
├── README.md                   # This file
├── init_scripts/               # Database initialization (runs once)
│   ├── 01_create_schemas.sql
│   ├── 02_omop_cdm_ddl.sql
│   ├── 03_omop_cdm_indices.sql
│   └── 04_omop_cdm_constraints.sql
├── load_vocabulary.sh          # Helper script to load vocabularies
├── configure_source.sh         # Helper script to configure WebAPI source
├── vocabulary_files/           # Place your ATHENA vocabulary files here
│   └── .gitkeep
└── postgres_data/              # PostgreSQL data (auto-generated, persisted)
    └── .gitkeep
```

## Troubleshooting

### Services Won't Start

**Problem:** Docker compose fails to start ATLAS services

**Solutions:**
1. Check port conflicts:
   ```bash
   lsof -i :8010    # ATLAS
   lsof -i :8007    # WebAPI
   lsof -i :5433    # PostgreSQL
   ```

2. Check Docker logs:
   ```bash
   docker logs atlas
   docker logs webapi
   docker logs atlas_db
   ```

3. Verify other services are running:
   ```bash
   docker compose ps
   ```

### WebAPI Not Initializing

**Problem:** WebAPI health check fails or takes too long

**Solutions:**
1. Wait 2-3 minutes for Flyway migrations to complete
2. Check WebAPI logs:
   ```bash
   docker logs webapi
   ```
3. Verify database connection:
   ```bash
   docker exec -it atlas_db psql -U atlas_user -d ohdsi -c "\dn"
   ```

### Vocabulary Loading Fails

**Problem:** `load_vocabulary.sh` reports errors

**Solutions:**
1. Verify all required CSV files are present in `vocabulary_files/`
2. Check file encoding (should be UTF-8 with tab delimiters)
3. Ensure database is running and accessible
4. Check available disk space (`df -h`)
5. Try loading files individually to identify problematic file

### ATLAS Shows No Data Sources

**Problem:** Data source doesn't appear in ATLAS after configuration

**Solutions:**
1. Wait 1-2 minutes for WebAPI cache to refresh
2. Verify source configuration:
   ```bash
   export PGPASSWORD=atlas_password
   psql -h localhost -p 5433 -U atlas_user -d ohdsi \
     -c "SELECT * FROM webapi.source;"
   ```
3. Check WebAPI can connect to database from within container:
   ```bash
   docker exec -it webapi curl http://localhost:8080/WebAPI/source/sources
   ```
4. Restart WebAPI:
   ```bash
   docker compose restart webapi
   ```

### Database Connection Errors

**Problem:** Scripts can't connect to database

**Solutions:**
1. Verify atlas_db is running:
   ```bash
   docker compose ps atlas_db
   ```
2. Test connection:
   ```bash
   export PGPASSWORD=atlas_password
   psql -h localhost -p 5433 -U atlas_user -d ohdsi -c "SELECT 1;"
   ```
3. Check if PostgreSQL is listening on 5433:
   ```bash
   netstat -an | grep 5433
   ```

### Reset Everything

If you want to completely reset the ATLAS installation:

```bash
# From app/ directory
docker compose down

# Remove all ATLAS data
rm -rf atlas/postgres_data/*

# Optionally remove vocabulary files if you want to re-download
# rm atlas/vocabulary_files/*.csv

# Restart services
docker compose up -d

# Wait for services to initialize, then re-run:
cd atlas
./load_vocabulary.sh
./configure_source.sh
```

## Next Steps

### Exploring ATLAS

1. **Browse Vocabularies**: Click "Search" in the left sidebar to explore concepts
2. **Create Concept Sets**: Group related concepts for research
3. **Data Sources**: View configured data sources and their schemas

### Loading Clinical Data

Currently, the CDM tables are empty. To populate them:

1. **Option 1: Synthea-to-OMOP ETL** (future work)
   - Convert FHIR data from Synthea to OMOP format
   - Load into cdm_schema

2. **Option 2: Manual ETL**
   - Write custom ETL scripts to populate CDM tables
   - Follow OMOP CDM conventions

3. **Option 3: Use existing OMOP data**
   - If you have OMOP CDM data from another source
   - Import into cdm_schema

### Advanced Features

Once you have clinical data loaded:

- **Cohort Generation**: Define patient cohorts using ATLAS
- **Characterization**: Analyze cohort characteristics
- **Population-Level Effect Estimation**: Compare outcomes between cohorts
- **Patient-Level Prediction**: Build predictive models

### Integration with CHARMTwinsights

Future integration possibilities:

1. Route ATLAS through CHARMTwinsights router
2. Implement authentication and authorization
3. Connect Synthea-generated FHIR data to OMOP ETL pipeline
4. Use ATLAS cohorts for model training in model_server
5. Integrate ATLAS cohorts with stat_server for analytics

## Resources

- [OHDSI Website](https://www.ohdsi.org/)
- [ATLAS GitHub](https://github.com/OHDSI/Atlas)
- [WebAPI GitHub](https://github.com/OHDSI/WebAPI)
- [OMOP CDM Documentation](https://ohdsi.github.io/CommonDataModel/)
- [OHDSI Forums](https://forums.ohdsi.org/)
- [The Book of OHDSI](https://ohdsi.github.io/TheBookOfOhdsi/)
- [ATHENA Vocabulary Browser](https://athena.ohdsi.org/)

## Support

For issues specific to this integration, please file an issue in the CHARMTwinsights repository.

For ATLAS/WebAPI issues, please consult the OHDSI forums or GitHub repositories.

