# ATLAS Data Persistence Guide

## What Persists Between Restarts?

All ATLAS data is stored in the PostgreSQL database at:
```
app/atlas/postgres_data/
```

**As long as this directory exists, everything persists:**
- ✅ Vocabulary data (5.86 million concepts, 5.5GB)
- ✅ Data source configuration
- ✅ User accounts and permissions
- ✅ Cohort definitions you create
- ✅ Concept sets you create
- ✅ Any results or analyses

## Safe Operations (Data Preserved)

These commands are **safe** and will NOT delete your data:

```bash
docker compose down          # Stop all containers
docker compose restart       # Restart containers
docker compose up -d         # Start containers
docker compose restart webapi atlas  # Restart specific services
```

## Destructive Operations (Data Lost!)

**⚠️ WARNING:** These will delete your vocabulary data (requiring 10-20 min reload):

```bash
./docker_clean.sh            # Deletes ALL database data including ATLAS
docker compose down -v       # The -v flag removes volumes
rm -rf app/atlas/postgres_data/  # Direct deletion
```

## If You Need to Clean the Database

### Option 1: Keep ATLAS, Clean Everything Else
```bash
cd app/
docker compose down

# Clean other services (but NOT atlas)
rm -rf model_server_db_data/
rm -rf hapi_db_data/
# DON'T touch atlas/postgres_data/

docker compose up -d
```

### Option 2: Fresh ATLAS Install
If you need to completely reset ATLAS:

```bash
cd app/
docker compose down
rm -rf atlas/postgres_data/
docker compose up -d

# Wait 2-3 minutes for initialization, then:
cd atlas/
./setup_atlas.sh              # Configure source, users, permissions
./load_vocabulary_docker.sh   # Reload vocabularies (10-20 minutes)
```

## What Gets Initialized Automatically?

When `atlas_db` starts with an empty `postgres_data/` directory, these scripts run **once**:

1. `01_create_schemas.sql` - Creates schemas (cdm_schema, vocabulary, results, temp, webapi)
2. `02_omop_cdm_ddl.sql` - Creates OMOP CDM 5.3 tables (144 tables)
3. `03_omop_cdm_indices.sql` - Creates indices
4. `04_omop_cdm_constraints.sql` - Creates constraints

**What you still need to do manually:**
- Load vocabulary files (`./load_vocabulary_docker.sh`)
- Configure data source with credentials (`./setup_atlas.sh`)
- Grant permissions and create users (`./setup_atlas.sh`)

## Quick Reference

| Data | Location | Size | Load Time | Persists? |
|------|----------|------|-----------|-----------|
| OMOP CDM Schema | `postgres_data/` | ~100MB | Auto (first run) | ✅ Yes |
| Vocabularies | `postgres_data/` | ~5.5GB | 10-20 min | ✅ Yes |
| Source Config | `postgres_data/` | <1MB | 1 second | ✅ Yes |
| Users/Permissions | `postgres_data/` | <1MB | 1 second | ✅ Yes |
| Your Cohorts | `postgres_data/` | Varies | N/A | ✅ Yes |

## Backing Up Your Data

To backup all ATLAS data:

```bash
# Create a backup
tar -czf atlas_backup_$(date +%Y%m%d).tar.gz app/atlas/postgres_data/

# Restore from backup
cd app/atlas/
tar -xzf atlas_backup_YYYYMMDD.tar.gz
```

## TL;DR

**Your vocabulary data WILL persist** as long as you:
1. Don't delete `app/atlas/postgres_data/`
2. Don't run `docker_clean.sh`
3. Don't use `docker compose down -v`

**Normal restarts are safe!** Use `docker compose down` and `docker compose up -d` freely.

