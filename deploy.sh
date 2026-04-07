#!/usr/bin/env bash
set -euo pipefail

# --- Configuration (override via env or databricks.yml variables) ---
APP_NAME="${APP_NAME:-landparcels-app-dev}"
LAKEBASE_PROJECT="${LAKEBASE_PROJECT:-landparcels}"
LAKEBASE_BRANCH="${LAKEBASE_BRANCH:-production}"
LAKEBASE_DATABASE="${LAKEBASE_DATABASE:-spatial}"
SOURCE_CODE_PATH="${SOURCE_CODE_PATH:-/Workspace/Users/stuart.lynn@databricks.com/.bundle/brickcon-landparcels/dev/files/src/app}"

echo "Building frontend..."
(cd src/frontend && npm run build)

echo "Deploying bundle..."
databricks bundle deploy "$@"

echo "Configuring app Lakebase resource and OBO auth..."
# The DAB Terraform provider doesn't yet support the 'postgres' resource type
# (only 'database' for Provisioned Lakebase) or user_api_scopes, so we
# configure these via the REST API after bundle deploy.
databricks api patch "/api/2.0/apps/${APP_NAME}" -p "${DATABRICKS_PROFILE:-brickcon}" --json "$(cat <<EOF
{
  "resources": [
    {
      "name": "postgres",
      "postgres": {
        "branch": "projects/${LAKEBASE_PROJECT}/branches/${LAKEBASE_BRANCH}",
        "database": "projects/${LAKEBASE_PROJECT}/branches/${LAKEBASE_BRANCH}/databases/${LAKEBASE_DATABASE}",
        "permission": "CAN_CONNECT_AND_CREATE"
      }
    }
  ],
  "user_api_scopes": ["sql"]
}
EOF
)"

echo "Redeploying app..."
databricks apps deploy "${APP_NAME}" \
  --source-code-path "${SOURCE_CODE_PATH}"
