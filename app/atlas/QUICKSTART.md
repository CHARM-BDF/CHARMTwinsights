# ATLAS Quick Start Guide

This guide will get you up and running with ATLAS in the CHARMTwinsights stack.

## Prerequisites

Before starting, ensure you have:

1. **Downloaded OMOP Vocabularies** from [ATHENA](https://athena.ohdsi.org/)
   - You'll need to create an account
   - Download at least the default vocabulary bundle
   - Extract the ZIP file to get CSV files

2. **Docker and Docker Compose** installed and running

## Step-by-Step Setup

### 1. Start All Services

From the `app/` directory:

```bash
docker compose up -d
```

Wait 2-3 minutes for all services to initialize. You can monitor progress:

```bash
docker compose logs -f webapi
```

Press Ctrl+C when you see messages about WebAPI initialization completing.

### 2. Verify Services Are Running

Check that ATLAS services are healthy:

```bash
docker compose ps
```

You should see `atlas`, `webapi`, and `atlas_db` with status "Up" or "healthy".

Test WebAPI:

```bash
curl http://localhost:8007/WebAPI/info
```

You should get a JSON response with WebAPI version information.

### 3. Place Vocabulary Files

Copy your downloaded OMOP vocabulary CSV files into the vocabulary directory:

```bash
cd atlas
cp /path/to/your/downloaded/vocabularies/*.csv vocabulary_files/
```

Verify the files are there:

```bash
ls -lh vocabulary_files/
```

You should see files like `CONCEPT.csv`, `VOCABULARY.csv`, etc.

### 4. Load Vocabularies

Run the vocabulary loading script:

```bash
./load_vocabulary.sh
```

This will:
- Check that all required files are present
- Test database connectivity
- Load vocabularies into the database (~5-15 minutes)
- Verify the loaded data

**Note:** This step takes time as vocabulary files can be large (GB of data).

### 5. Configure WebAPI Source

Register the OMOP CDM data source with WebAPI:

```bash
./configure_source.sh
```

This will:
- Verify WebAPI is initialized
- Check vocabulary data is loaded
- Create the "Synthea OMOP CDM 5.3" data source
- Configure schema mappings

### 6. Access ATLAS

Open your browser and go to:

```
http://localhost:8006/atlas/
```

You should see the ATLAS interface!

**Note:** The `/atlas/` path is required to access the ATLAS frontend.

### 7. Explore Vocabularies

In ATLAS:

1. Click **"Search"** in the left sidebar
2. Try searching for concepts like:
   - "diabetes"
   - "hypertension"
   - "acetaminophen"
3. Click on concepts to see details
4. Explore relationships and hierarchies

## Verify Everything Works

### Check Data Source

In ATLAS:
1. Click **"Configuration"** (gear icon in bottom left)
2. Click **"Data Sources"**
3. You should see **"Synthea OMOP CDM 5.3"**
4. Click the source name to see details

### Check Vocabulary Counts

In your terminal:

```bash
export PGPASSWORD=atlas_password
psql -h localhost -p 5433 -U atlas_user -d ohdsi -c "SELECT COUNT(*) FROM vocabulary.concept;"
```

You should see a count in the millions (typical vocabulary has 5-7 million concepts).

## Troubleshooting

### WebAPI Won't Start

If WebAPI is unhealthy or stuck:

```bash
# Check logs
docker logs webapi

# Restart WebAPI
docker compose restart webapi

# Wait 2-3 minutes, then check
curl http://localhost:8007/WebAPI/info
```

### Vocabulary Loading Fails

If vocabulary loading has errors:

```bash
# Check database is accessible
export PGPASSWORD=atlas_password
psql -h localhost -p 5433 -U atlas_user -d ohdsi -c "SELECT 1;"

# Check disk space
df -h

# Try loading a single file manually to debug
psql -h localhost -p 5433 -U atlas_user -d ohdsi \
  -c "\COPY vocabulary.vocabulary FROM 'vocabulary_files/VOCABULARY.csv' WITH DELIMITER E'\t' CSV HEADER QUOTE E'\b';"
```

### ATLAS Shows No Data Source

If the data source doesn't appear:

```bash
# Restart WebAPI to refresh cache
docker compose restart webapi

# Wait 1-2 minutes, then refresh ATLAS in your browser

# Verify source exists in database
export PGPASSWORD=atlas_password
psql -h localhost -p 5433 -U atlas_user -d ohdsi \
  -c "SELECT * FROM webapi.source;"
```

### Port Conflicts

If ports are already in use:

```bash
# Check what's using ATLAS ports
lsof -i :8006
lsof -i :8007
lsof -i :5433

# Stop conflicting services or modify docker-compose.yml ports
```

## What's Next?

Now that ATLAS is running with vocabularies loaded:

1. **Explore Vocabularies**: Search for medical concepts, drugs, conditions
2. **Create Concept Sets**: Group related concepts for research
3. **Learn ATLAS**: Visit the [OHDSI Tutorial Videos](https://www.ohdsi.org/tutorial-videos/)

### Future: Load Clinical Data

Currently, your OMOP CDM tables are empty (only vocabularies are loaded). To populate with clinical data:

1. **Option 1**: Wait for Synthea-to-OMOP ETL integration (future enhancement)
2. **Option 2**: Manually create ETL scripts to convert FHIR to OMOP
3. **Option 3**: Import existing OMOP CDM data if available

Once you have clinical data, you can:
- Define cohorts based on conditions, drugs, procedures
- Characterize patient populations
- Run observational studies

## Getting Help

- **ATLAS Documentation**: See [`README.md`](README.md) in this directory
- **CHARMTwinsights Issues**: File issues in the GitHub repository
- **OHDSI Forums**: [https://forums.ohdsi.org/](https://forums.ohdsi.org/)
- **OHDSI Documentation**: [https://ohdsi.github.io/TheBookOfOhdsi/](https://ohdsi.github.io/TheBookOfOhdsi/)

## Summary of Ports

- **ATLAS Frontend**: http://localhost:8006/atlas/
- **WebAPI**: http://localhost:8007/WebAPI/
- **PostgreSQL**: localhost:5433
  - Database: `ohdsi`
  - User: `atlas_user`
  - Password: `atlas_password`

Enjoy exploring OMOP vocabularies with ATLAS!

