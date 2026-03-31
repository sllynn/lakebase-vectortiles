#!/usr/bin/env bash
set -euo pipefail

echo "Building frontend..."
(cd src/frontend && npm run build)

echo "Deploying bundle..."
databricks bundle deploy "$@"

echo "Redeploying app..."
databricks apps deploy landparcels-app-dev \
  --source-code-path /Workspace/Users/stuart.lynn@databricks.com/.bundle/brickcon-landparcels/dev/files/src/app
