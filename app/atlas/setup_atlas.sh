#!/bin/bash
# Quick setup script for ATLAS after a fresh database initialization
# Run this AFTER docker compose up -d if you've cleaned the database

set -e

DB_CONTAINER="atlas_db"
DB_USER="atlas_user"
DB_NAME="ohdsi"

echo "=========================================="
echo "ATLAS Post-Installation Setup"
echo "=========================================="
echo ""

# Wait for database
echo "Checking database..."
if ! docker exec $DB_CONTAINER pg_isready -U $DB_USER -d $DB_NAME -t 0 > /dev/null 2>&1; then
  echo "Error: Database not ready. Run 'docker compose up -d' first."
  exit 1
fi
echo "✓ Database ready"
echo ""

# Wait for WebAPI to initialize
echo "Waiting for WebAPI to initialize (this may take 2-3 minutes)..."
sleep 30
for i in {1..12}; do
  if curl -s http://localhost:8010/WebAPI/info > /dev/null 2>&1; then
    echo "✓ WebAPI ready"
    break
  fi
  echo "  Still waiting... ($i/12)"
  sleep 10
done
echo ""

# Configure data source with credentials
echo "Configuring data source..."
docker exec -i $DB_CONTAINER psql -U $DB_USER -d $DB_NAME <<'EOF' > /dev/null
-- Insert source
INSERT INTO webapi.source (source_id, source_name, source_key, source_connection, source_dialect, username, password)
SELECT 1, 'OMOP CDM 5.3', 'OMOP_CDM_5_3', 'jdbc:postgresql://atlas_db:5432/ohdsi', 'postgresql', 'atlas_user', 'atlas_password'
WHERE NOT EXISTS (SELECT 1 FROM webapi.source WHERE source_id = 1);

-- Update if exists
UPDATE webapi.source 
SET username = 'atlas_user', password = 'atlas_password'
WHERE source_id = 1 AND (username IS NULL OR password IS NULL);

-- Insert daimons
INSERT INTO webapi.source_daimon (source_daimon_id, source_id, daimon_type, table_qualifier, priority)
SELECT 1, 1, 0, 'cdm_schema', 2 WHERE NOT EXISTS (SELECT 1 FROM webapi.source_daimon WHERE source_daimon_id = 1);
INSERT INTO webapi.source_daimon (source_daimon_id, source_id, daimon_type, table_qualifier, priority)
SELECT 2, 1, 1, 'vocabulary', 2 WHERE NOT EXISTS (SELECT 1 FROM webapi.source_daimon WHERE source_daimon_id = 2);
INSERT INTO webapi.source_daimon (source_daimon_id, source_id, daimon_type, table_qualifier, priority)
SELECT 3, 1, 2, 'results', 2 WHERE NOT EXISTS (SELECT 1 FROM webapi.source_daimon WHERE source_daimon_id = 3);
INSERT INTO webapi.source_daimon (source_daimon_id, source_id, daimon_type, table_qualifier, priority)
SELECT 4, 1, 5, 'temp', 2 WHERE NOT EXISTS (SELECT 1 FROM webapi.source_daimon WHERE source_daimon_id = 4);
EOF
echo "✓ Data source configured"
echo ""

# Grant all permissions to public role
echo "Configuring permissions..."
docker exec -i $DB_CONTAINER psql -U $DB_USER -d $DB_NAME <<'EOF' > /dev/null
-- Grant all permissions to public role
INSERT INTO webapi.sec_role_permission (role_id, permission_id)
SELECT 1, id FROM webapi.sec_permission
WHERE NOT EXISTS (
    SELECT 1 FROM webapi.sec_role_permission 
    WHERE role_id = 1 AND permission_id = webapi.sec_permission.id
);
EOF
echo "✓ Permissions granted to public role"
echo ""

# Create admin user
echo "Creating admin user..."
docker exec -i $DB_CONTAINER psql -U $DB_USER -d $DB_NAME <<'EOF' > /dev/null
-- Create admin user
INSERT INTO webapi.sec_user (id, login, name) 
VALUES (1, 'admin', 'Administrator')
ON CONFLICT DO NOTHING;

-- Assign to admin, public, and Atlas users roles
INSERT INTO webapi.sec_user_role (user_id, role_id)
SELECT 1, 2 WHERE NOT EXISTS (SELECT 1 FROM webapi.sec_user_role WHERE user_id = 1 AND role_id = 2);
INSERT INTO webapi.sec_user_role (user_id, role_id)
SELECT 1, 1 WHERE NOT EXISTS (SELECT 1 FROM webapi.sec_user_role WHERE user_id = 1 AND role_id = 1);
INSERT INTO webapi.sec_user_role (user_id, role_id)
SELECT 1, 10 WHERE NOT EXISTS (SELECT 1 FROM webapi.sec_user_role WHERE user_id = 1 AND role_id = 10);
EOF
echo "✓ Admin user created"
echo ""

# Restart WebAPI to pick up changes
echo "Restarting WebAPI..."
docker compose restart webapi > /dev/null 2>&1
sleep 15
echo "✓ WebAPI restarted"
echo ""

echo "=========================================="
echo "Setup Complete!"
echo "=========================================="
echo ""
echo "ATLAS is ready at: http://localhost:8010/atlas/"
echo ""
echo "Next step: Load vocabularies with ./load_vocabulary_docker.sh"
echo "(Skip if you already have vocabularies loaded)"
echo ""

