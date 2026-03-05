# Databricks notebook source
# MAGIC %md
# MAGIC # Download OS Terrain 50
# MAGIC Downloads OS Terrain 50 raster data via osdatahub, then loads into Lakebase
# MAGIC using raster2pgsql.

# COMMAND ----------

# MAGIC %pip install osdatahub databricks-sdk
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %sh apt-get update && apt-get install -y gdal-bin libgdal-dev postgis

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("lakebase_project_id", "landparcels")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
LAKEBASE_PROJECT_ID = dbutils.widgets.get("lakebase_project_id")

VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/os_terrain"
LOCAL_DIR = "/tmp/os_terrain"
SRID = "27700"
LAKEBASE_DB = "spatial"
LAKEBASE_TABLE = "terrain"

import os
os.makedirs(VOLUME_PATH, exist_ok=True)
os.makedirs(LOCAL_DIR, exist_ok=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Volume

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.os_terrain")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download OS Terrain 50

# COMMAND ----------

from osdatahub import DataPackageDownload

# OS Terrain 50 ASCII Grid product code
# You may need an OS Data Hub API key set as an env var or secret
api_key = dbutils.secrets.get(scope="os-data-hub", key="api-key")

# TODO: Download OS Terrain 50 ASCII grid tiles
# dpd = DataPackageDownload(api_key)
# dpd.download(product_id="...", output_dir=VOLUME_PATH)

print(f"Download complete. Files in {VOLUME_PATH}:")
asc_files = [f for f in os.listdir(VOLUME_PATH) if f.lower().endswith(".asc")]
print(f"  {len(asc_files)} ASC files found")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate SQL via raster2pgsql

# COMMAND ----------

import glob
import subprocess

rasters = glob.glob(f"{VOLUME_PATH}/*.asc")
output_sql = os.path.join(LOCAL_DIR, f"{LAKEBASE_TABLE}.sql")

cmd = [
    "raster2pgsql",
    "-I",       # create GiST index
    "-C",       # apply raster constraints
    "-d",       # drop and recreate table
    "-e",       # execute each statement individually
    "-M",       # vacuum analyze
    "-F",       # add filename column
    "-l", "2,4,8",       # overviews
    "-t", "512x512",     # tile size
    "-s", SRID,
    *rasters,
    f"public.{LAKEBASE_TABLE}",
]

print("Running:", " ".join(cmd))

with open(output_sql, "w") as f:
    subprocess.run(cmd, check=True, stdout=f)

print(f"Generated SQL at: {output_sql}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load into Lakebase

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

# Find project, branch, endpoint
projects = list(w.postgres.list_projects())
project = [p for p in projects if p.name.endswith(f"/{LAKEBASE_PROJECT_ID}")][0]
branches = list(w.postgres.list_branches(parent=project.name))
branch = branches[0]
endpoints = list(w.postgres.list_endpoints(parent=branch.name))
endpoint = endpoints[0]
roles = list(w.postgres.list_roles(parent=branch.name))
role = roles[0]

host = endpoint.status.hosts.host
pg_user = role.status.postgres_role
cred = w.postgres.generate_database_credential(endpoint=endpoint.name)

os.environ["PGPASSWORD"] = cred.token

# COMMAND ----------

# MAGIC %md
# MAGIC ## Enable PostGIS Raster Extension

# COMMAND ----------

import psycopg

conninfo = f"host={host} port=5432 dbname={LAKEBASE_DB} user={pg_user} password={cred.token} sslmode=require"
with psycopg.connect(conninfo) as conn:
    conn.execute("CREATE EXTENSION IF NOT EXISTS postgis;")
    conn.execute("CREATE EXTENSION IF NOT EXISTS postgis_raster;")
    conn.commit()
    print("PostGIS raster extension enabled")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute raster2pgsql SQL

# COMMAND ----------

import subprocess

result = subprocess.run(
    [
        "psql",
        f"-h", host,
        "--set=sslmode=require",
        "-d", LAKEBASE_DB,
        "-U", pg_user,
        "-f", output_sql,
    ],
    capture_output=True,
    text=True,
)

if result.returncode == 0:
    print("Raster data loaded successfully")
else:
    print(f"Error: {result.stderr}")
    print(f"Output: {result.stdout[-2000:]}")
