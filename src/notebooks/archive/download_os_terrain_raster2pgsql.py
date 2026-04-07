# Databricks notebook source
# MAGIC %md
# MAGIC # Download OS Terrain 50
# MAGIC Downloads OS Terrain 50 raster data via osdatahub, then loads into Lakebase
# MAGIC using raster2pgsql.

# COMMAND ----------

# MAGIC %pip install osdatahub==1.3.4 databricks-sdk==0.96.0 psycopg[binary]==3.3.3 tqdm==4.67.1

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %sh sudo apt-get update -qq && sudo apt-get install -y -qq gdal-bin libgdal-dev postgis 2>&1 | tail -5 || echo "apt-get install returned non-zero (packages may already be installed)"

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
WARPED_DIR = "/tmp/os_terrain_3857"
SOURCE_SRID = "27700"
TARGET_SRID = "3857"
LAKEBASE_DB = "spatial"
LAKEBASE_TABLE = "terrain"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.os_terrain")

import os
os.makedirs(VOLUME_PATH, exist_ok=True)
os.makedirs(LOCAL_DIR, exist_ok=True)
os.makedirs(WARPED_DIR, exist_ok=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate Lakebase connection (fail fast before long-running steps)

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import psycopg

w = WorkspaceClient()

projects = list(w.postgres.list_projects())
project = [p for p in projects if p.name.endswith(f"/{LAKEBASE_PROJECT_ID}")][0]
branches = list(w.postgres.list_branches(parent=project.name))
branch = branches[0]
endpoints = list(w.postgres.list_endpoints(parent=branch.name))
endpoint = endpoints[0]
roles = list(w.postgres.list_roles(parent=branch.name))

me = w.current_user.me()
my_id = me.user_name
pg_user = None
for role in roles:
    if role.status and role.status.postgres_role == my_id:
        pg_user = role.status.postgres_role
        break
if pg_user is None:
    raise RuntimeError(f"No Lakebase role found for user {my_id}. Available roles: {[r.status.postgres_role for r in roles]}")

host = endpoint.status.hosts.host
cred = w.postgres.generate_database_credential(endpoint=endpoint.name)

conninfo = f"host={host} port=5432 dbname={LAKEBASE_DB} user={pg_user} password={cred.token} sslmode=require"
with psycopg.connect(conninfo) as conn:
    conn.execute("SELECT 1")
    print(f"Lakebase connection OK (user={pg_user}, host={host})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download OS Terrain 50

# COMMAND ----------

import zipfile
import shutil

def ensure_asc_files(base_path):
    """Ensure all ASC files are extracted from inner ZIPs and copied to the Volume root."""
    extracted = 0
    copied = 0
    for root, dirs, fnames in os.walk(base_path):
        for fname in fnames:
            if not fname.lower().endswith(".zip"):
                continue
            zip_path = os.path.join(root, fname)
            # Check if there's already a corresponding ASC in the same directory
            try:
                with zipfile.ZipFile(zip_path, "r") as zf:
                    asc_entries = [e for e in zf.namelist() if e.lower().endswith(".asc")]
                    for entry in asc_entries:
                        asc_name = os.path.basename(entry)
                        local_path = os.path.join(root, asc_name)
                        if not os.path.exists(local_path):
                            zf.extract(entry, root)
                            # extractall preserves paths, so move if nested
                            extracted_path = os.path.join(root, entry)
                            if extracted_path != local_path and os.path.exists(extracted_path):
                                shutil.move(extracted_path, local_path)
                            extracted += 1
            except zipfile.BadZipFile:
                pass

    # Copy all ASC files to the Volume root so they're easy to find
    for root, dirs, fnames in os.walk(base_path):
        if root == base_path:
            continue  # skip files already at root
        for fname in fnames:
            if fname.lower().endswith(".asc"):
                src = os.path.join(root, fname)
                dst = os.path.join(base_path, fname)
                if not os.path.exists(dst):
                    shutil.copy2(src, dst)
                    copied += 1

    print(f"  Extracted {extracted} ASC files from ZIPs, copied {copied} to Volume root")

# Scan for ASC files at Volume root
asc_files = [os.path.join(VOLUME_PATH, f) for f in os.listdir(VOLUME_PATH) if f.lower().endswith(".asc")]
found_prefixes = set(os.path.basename(f).upper()[:2] for f in asc_files)

# Check for known grid squares that should exist
REQUIRED_GRID_SQUARES = ["TQ", "TL", "TF", "TG", "TM", "SE", "SK", "SP", "SU", "ST", "SX"]
missing = [gs for gs in REQUIRED_GRID_SQUARES if gs not in found_prefixes]

if not missing:
    print(f"Found {len(asc_files)} ASC files at Volume root, all required grid squares present")
else:
    print(f"Missing grid squares: {missing}. Extracting from inner ZIPs...")

    # First ensure the outer ZIP has been extracted (creates data/ subdirectories)
    from osdatahub import OpenDataDownload
    dl = OpenDataDownload("Terrain50")
    files = dl.product_list()
    asc_file = [f for f in files if "ASCII" in f.get("format", "")][0]
    zip_path = os.path.join(VOLUME_PATH, asc_file["fileName"])

    if not os.path.exists(zip_path):
        print(f"Downloading {asc_file['fileName']} ({asc_file['size'] / 1e6:.0f} MB)...")
        dl.download(output_dir=VOLUME_PATH, file_name=asc_file["fileName"])

    # Extract outer ZIP if data/ directory doesn't have all grid squares
    data_dir = os.path.join(VOLUME_PATH, "data")
    if not os.path.isdir(data_dir):
        print("Extracting outer ZIP...")
        with zipfile.ZipFile(zip_path, "r") as outer:
            outer.extractall(VOLUME_PATH)

    # Extract ASC files from inner ZIPs and copy to root
    ensure_asc_files(VOLUME_PATH)

    # Re-scan
    asc_files = [os.path.join(VOLUME_PATH, f) for f in os.listdir(VOLUME_PATH) if f.lower().endswith(".asc")]
    print(f"Now have {len(asc_files)} ASC files at Volume root")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reproject to Web Mercator (EPSG:3857)

# COMMAND ----------

import subprocess
from concurrent.futures import ThreadPoolExecutor

def warp_file(asc_path):
    """Reproject a single ASC file from 27700 to 3857 using gdalwarp."""
    basename = os.path.basename(asc_path).replace(".asc", "_3857.tif")
    out_path = os.path.join(WARPED_DIR, basename)
    # Always re-warp to ensure -tap alignment is applied
    # if os.path.exists(out_path):
    #     return out_path
    subprocess.run(
        [
            "gdalwarp",
            "-overwrite",
            "-s_srs", f"EPSG:{SOURCE_SRID}",
            "-t_srs", f"EPSG:{TARGET_SRID}",
            "-tr", "50", "50",  # consistent 50m pixel size
            "-tap",             # target aligned pixels — common grid origin
            "-r", "bilinear",
            "-dstnodata", "-9999",  # preserve nodata as -9999
            "-of", "GTiff",
            asc_path,
            out_path,
        ],
        check=True,
    )
    return out_path

from tqdm import tqdm

print(f"Reprojecting {len(asc_files)} files from EPSG:{SOURCE_SRID} to EPSG:{TARGET_SRID}...")
with ThreadPoolExecutor(max_workers=os.cpu_count() or 8) as pool:
    warped_files = list(tqdm(pool.map(warp_file, asc_files), total=len(asc_files), desc="Warping"))
print(f"Reprojected {len(warped_files)} files to {WARPED_DIR}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate SQL via raster2pgsql

# COMMAND ----------

# warped_files populated from reprojection step above
rasters = warped_files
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
    "-s", TARGET_SRID,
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

# Refresh credential (the token from the early validation may have expired)
cred = w.postgres.generate_database_credential(endpoint=endpoint.name)
conninfo = f"host={host} port=5432 dbname={LAKEBASE_DB} user={pg_user} password={cred.token} sslmode=require"
os.environ["PGPASSWORD"] = cred.token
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
