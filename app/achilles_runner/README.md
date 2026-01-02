# ACHILLES Runner

This service runs the official OHDSI ACHILLES R package to generate complete data characterization reports for your OMOP CDM database.

## What is ACHILLES?

ACHILLES (Automated Characterization of Health Information at Large-scale Longitudinal Evidence Systems) generates comprehensive summary statistics and data quality reports for OMOP CDM databases. These reports power ATLAS's Data Sources visualization and provide detailed insights into your data.

## Quick Start vs Full ACHILLES

### Quick Start (Automatic)

When you run `POST /achilles/run` via the `omop_etl_server`, it executes **simplified SQL-based statistics** that:
- ✅ Populates basic record counts for ATLAS Search
- ✅ Enables Concept Sets and Cohort Definitions
- ✅ Fast (seconds)
- ✅ Runs automatically

### Full ACHILLES (Manual)

For complete ATLAS Data Sources reports with detailed visualizations:

```bash
cd /path/to/CHARMTwinsights/app
docker compose run --rm achilles_runner
```

This runs the **full OHDSI ACHILLES R package** which:
- ✅ Generates 100+ analyses and statistical summaries
- ✅ Powers ATLAS Data Sources dashboards and treemaps
- ✅ Includes distribution statistics and data quality checks
- ⏱️ Takes longer (minutes to hours depending on data size)
- 🔧 Run on-demand when you need detailed reports

## When to Run Full ACHILLES

Run the full ACHILLES runner:
- After loading significant amounts of new data
- Before presenting data to stakeholders
- When you need detailed Data Sources reports in ATLAS
- For comprehensive data quality assessments

## Configuration

The runner uses environment variables from `docker-compose.yml`:

| Variable | Default | Description |
|----------|---------|-------------|
| `DB_HOST` | `atlas_db` | PostgreSQL host |
| `DB_PORT` | `5432` | PostgreSQL port |
| `DB_NAME` | `ohdsi` | Database name |
| `DB_USER` | `atlas_user` | Database user |
| `DB_PASSWORD` | `atlas_password` | Database password |
| `CDM_SCHEMA` | `cdm_schema` | OMOP CDM schema |
| `VOCAB_SCHEMA` | `vocabulary` | Vocabulary schema |
| `RESULTS_SCHEMA` | `results` | Results schema |
| `CDM_VERSION` | `5.3` | OMOP CDM version |
| `SOURCE_NAME` | `SYNTHEA_OMOP` | Data source name |
| `SMALL_CELL_COUNT` | `5` | Min count for reporting |
| `NUM_THREADS` | `2` | Parallel threads |

## Output

ACHILLES results are stored in:
- **Database**: `results.achilles_results` and related tables
- **Volume**: `achilles_output` (logs and intermediate files)

## Troubleshooting

### Container fails to start
```bash
# Check the build logs
docker compose build achilles_runner

# Check if atlas_db is healthy
docker compose ps atlas_db
```

### ACHILLES run fails
```bash
# View logs
docker compose logs achilles_runner

# Check database connection
docker compose exec atlas_db psql -U atlas_user -d ohdsi -c "SELECT COUNT(*) FROM cdm_schema.person;"
```

### Results not appearing in ATLAS
1. Restart WebAPI: `docker compose restart webapi`
2. Clear browser cache
3. Check that results are in database:
   ```sql
   SELECT COUNT(*) FROM results.achilles_results;
   SELECT COUNT(*) FROM results.concept_hierarchy;
   ```

## Architecture

```
┌─────────────────────┐
│  achilles_runner    │ ← On-demand Docker service
│  (R + ACHILLES pkg) │
└──────────┬──────────┘
           │
           ↓
    ┌─────────────┐
    │  atlas_db   │ ← PostgreSQL (OMOP CDM + Results)
    └──────┬──────┘
           │
           ↓
    ┌─────────────┐
    │   ATLAS     │ ← Web UI for viewing results
    └─────────────┘
```

## Files

- `Dockerfile` - Builds R environment with ACHILLES
- `run_achilles.R` - R script that executes ACHILLES
- `README.md` - This file

## Learn More

- [ACHILLES on GitHub](https://github.com/OHDSI/Achilles)
- [ACHILLES Documentation](https://ohdsi.github.io/Achilles/)
- [OHDSI Book](https://ohdsi.github.io/TheBookOfOhdsi/)



