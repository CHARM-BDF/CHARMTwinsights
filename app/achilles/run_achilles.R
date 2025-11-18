#!/usr/bin/env Rscript

# Achilles Analysis Runner for OMOP CDM
# Generates descriptive statistics for ATLAS
# Based on https://github.com/sudoshi/Synthea2OMOP-ETL

library(Achilles)
library(DatabaseConnector)

# Get database connection details from environment variables
db_host <- Sys.getenv("DB_HOST", "atlas_db")
db_port <- Sys.getenv("DB_PORT", "5432")
db_name <- Sys.getenv("DB_NAME", "ohdsi")
db_user <- Sys.getenv("DB_USER", "atlas_user")
db_password <- Sys.getenv("DB_PASSWORD", "atlas_password")
cdm_schema <- Sys.getenv("CDM_SCHEMA", "cdm_schema")
vocab_schema <- Sys.getenv("VOCAB_SCHEMA", "vocabulary")
results_schema <- Sys.getenv("RESULTS_SCHEMA", "results")

cat("=================================================\n")
cat("Achilles Analysis for OMOP CDM\n")
cat("=================================================\n")
cat("Database:", db_name, "\n")
cat("Host:", db_host, "\n")
cat("CDM Schema:", cdm_schema, "\n")
cat("Vocabulary Schema:", vocab_schema, "\n")
cat("Results Schema:", results_schema, "\n")
cat("=================================================\n\n")

# Create connection details
connectionDetails <- DatabaseConnector::createConnectionDetails(
  dbms = "postgresql",
  server = paste0(db_host, "/", db_name),
  port = db_port,
  user = db_user,
  password = db_password
)

# Test connection
cat("Testing database connection...\n")
tryCatch({
  conn <- DatabaseConnector::connect(connectionDetails)
  DatabaseConnector::disconnect(conn)
  cat("✓ Database connection successful\n\n")
}, error = function(e) {
  cat("✗ Database connection failed:", conditionMessage(e), "\n")
  quit(status = 1)
})

# Run Achilles analysis
cat("Running Achilles analysis...\n")
cat("This may take several minutes depending on data size...\n\n")

tryCatch({
  result <- Achilles::achilles(
    connectionDetails = connectionDetails,
    cdmDatabaseSchema = cdm_schema,
    vocabDatabaseSchema = vocab_schema,
    resultsDatabaseSchema = results_schema,
    sourceName = "Synthea",
    cdmVersion = "5.3",
    numThreads = 2,
    outputFolder = "/app/output",
    createTable = TRUE,
    createIndices = TRUE,
    sqlOnly = FALSE,
    optimizeAtlasCache = TRUE
  )
  
  cat("\n=================================================\n")
  cat("✓ Achilles analysis completed successfully!\n")
  cat("=================================================\n")
  cat("Results have been written to the", results_schema, "schema\n")
  cat("ATLAS should now be able to display statistics\n")
  cat("=================================================\n")
  
}, error = function(e) {
  cat("\n=================================================\n")
  cat("✗ Achilles analysis failed\n")
  cat("=================================================\n")
  cat("Error:", conditionMessage(e), "\n")
  cat("=================================================\n")
  quit(status = 1)
})

# Keep container running if in watch mode
if (Sys.getenv("ACHILLES_WATCH_MODE") == "true") {
  cat("\nWatch mode enabled. Container will keep running.\n")
  cat("Achilles will re-run when triggered.\n")
  while(TRUE) {
    Sys.sleep(3600)  # Sleep for 1 hour
  }
}



