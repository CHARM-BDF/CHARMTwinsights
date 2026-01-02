#!/usr/bin/env Rscript

# ACHILLES Runner Script
# Runs OHDSI ACHILLES data characterization on OMOP CDM database

library(Achilles)
library(DatabaseConnector)

cat("========================================\n")
cat("ACHILLES Data Characterization Runner\n")
cat("========================================\n\n")

# Read configuration from environment variables
db_host <- Sys.getenv("DB_HOST", "atlas_db")
db_port <- as.integer(Sys.getenv("DB_PORT", "5432"))
db_name <- Sys.getenv("DB_NAME", "ohdsi")
db_user <- Sys.getenv("DB_USER", "atlas_user")
db_password <- Sys.getenv("DB_PASSWORD", "atlas_password")

cdm_schema <- Sys.getenv("CDM_SCHEMA", "cdm_schema")
vocab_schema <- Sys.getenv("VOCAB_SCHEMA", "vocabulary")
results_schema <- Sys.getenv("RESULTS_SCHEMA", "results")
cdm_version <- Sys.getenv("CDM_VERSION", "5.3")
source_name <- Sys.getenv("SOURCE_NAME", "SYNTHEA_OMOP")
small_cell_count <- as.integer(Sys.getenv("SMALL_CELL_COUNT", "5"))
num_threads <- as.integer(Sys.getenv("NUM_THREADS", "1"))

cat(sprintf("Database: %s:%s/%s\n", db_host, db_port, db_name))
cat(sprintf("CDM Schema: %s\n", cdm_schema))
cat(sprintf("Vocabulary Schema: %s\n", vocab_schema))
cat(sprintf("Results Schema: %s\n", results_schema))
cat(sprintf("CDM Version: %s\n", cdm_version))
cat(sprintf("Source Name: %s\n", source_name))
cat(sprintf("Small Cell Count: %d\n", small_cell_count))
cat(sprintf("Threads: %d\n\n", num_threads))

# Create connection details
cat("Creating database connection...\n")
connectionDetails <- createConnectionDetails(
  dbms = "postgresql",
  server = sprintf("%s/%s", db_host, db_name),
  port = db_port,
  user = db_user,
  password = db_password
)

# Test connection
tryCatch({
  connection <- connect(connectionDetails)
  cat("✓ Database connection successful\n\n")
  disconnect(connection)
}, error = function(e) {
  cat("✗ Database connection failed:\n")
  cat(sprintf("  %s\n", e$message))
  quit(status = 1)
})

# Run ACHILLES
cat("Starting ACHILLES analysis...\n")
cat("This may take several minutes depending on data size.\n\n")

start_time <- Sys.time()

tryCatch({
  result <- achilles(
    connectionDetails = connectionDetails,
    cdmDatabaseSchema = cdm_schema,
    resultsDatabaseSchema = results_schema,
    vocabDatabaseSchema = vocab_schema,
    sourceName = source_name,
    cdmVersion = cdm_version,
    smallCellCount = small_cell_count,
    createTable = TRUE,
    createIndices = TRUE,
    numThreads = num_threads,
    outputFolder = "/achilles/output",
    verboseMode = TRUE
  )
  
  end_time <- Sys.time()
  duration <- difftime(end_time, start_time, units = "secs")
  
  cat("\n========================================\n")
  cat("✓ ACHILLES completed successfully!\n")
  cat(sprintf("Duration: %.1f seconds\n", as.numeric(duration)))
  cat("========================================\n")
  
  quit(status = 0)
  
}, error = function(e) {
  cat("\n========================================\n")
  cat("✗ ACHILLES failed:\n")
  cat(sprintf("  %s\n", e$message))
  cat("========================================\n")
  quit(status = 1)
})



