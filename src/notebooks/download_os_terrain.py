# Databricks notebook source
# MAGIC %md
# MAGIC # Download OS Terrain 50
# MAGIC Downloads OS Terrain 50 raster data via osdatahub, then loads into Lakebase
# MAGIC using raster2pgsql.

# COMMAND ----------

# MAGIC %pip install osdatahub==1.3.4 databricks-sdk==0.96.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %sh apt-get update -qq && apt-get install -y -qq gdal-bin libgdal-dev postgis 2>&1 | tail -5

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

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.os_terrain")

import os
os.makedirs(VOLUME_PATH, exist_ok=True)
os.makedirs(LOCAL_DIR, exist_ok=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download OS Terrain 50

# COMMAND ----------

from osdatahub import OpenDataDownload
import zipfile

# OS Terrain 50 is an OpenData product (no API key needed)
dl = OpenDataDownload("Terrain50")
files = dl.product_list()

# Find the ASCII Grid + GML file
asc_file = [f for f in files if "ASCII" in f.get("format", "")][0]
zip_path = os.path.join(VOLUME_PATH, asc_file["fileName"])

print(f"Downloading {asc_file['fileName']} ({asc_file['size'] / 1e6:.0f} MB)...")
dl.download(output_dir=VOLUME_PATH, file_name=asc_file["fileName"])

# Extract ASC files from the ZIP
print("Extracting ASC files...")
with zipfile.ZipFile(zip_path, "r") as zf:
    asc_entries = [e for e in zf.namelist() if e.lower().endswith(".asc")]
    for entry in asc_entries:
        zf.extract(entry, VOLUME_PATH)

asc_files = []
for root, dirs, fnames in os.walk(VOLUME_PATH):
    for fname in fnames:
        if fname.lower().endswith(".asc"):
            asc_files.append(os.path.join(root, fname))

print(f"Extracted {len(asc_files)} ASC files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate SQL via raster2pgsql

# COMMAND ----------

import subprocess

# asc_files populated from extraction step above
rasters = asc_files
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
