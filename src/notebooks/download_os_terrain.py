# Databricks notebook source
# MAGIC %md
# MAGIC # Download OS Terrain 50
# MAGIC Downloads OS Terrain 50 raster data via osdatahub, generates Terrain-RGB
# MAGIC tiles (Mapbox encoding) and stores them in a Lakebase table. These tiles
# MAGIC can be used with MapLibre's `raster-dem` source for hillshade and 3D terrain.

# COMMAND ----------

# MAGIC %pip install osdatahub==1.3.4 databricks-sdk==0.96.0 psycopg[binary]==3.3.3 tqdm==4.67.1 rasterio==1.4.3

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %sh sudo apt-get update -qq && sudo apt-get install -y -qq gdal-bin libgdal-dev 2>&1 | tail -5 || echo "apt-get install returned non-zero (packages may already be installed)"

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
LAKEBASE_DB = "spatial"
TILES_TABLE = "terrain_tiles"
ZOOM_LEVELS = list(range(8, 15))  # 8, 9, 10, 11, 12, 13, 14

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.os_terrain")

import os
os.makedirs(VOLUME_PATH, exist_ok=True)
os.makedirs(LOCAL_DIR, exist_ok=True)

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
            try:
                with zipfile.ZipFile(zip_path, "r") as zf:
                    asc_entries = [e for e in zf.namelist() if e.lower().endswith(".asc")]
                    for entry in asc_entries:
                        asc_name = os.path.basename(entry)
                        local_path = os.path.join(root, asc_name)
                        if not os.path.exists(local_path):
                            zf.extract(entry, root)
                            extracted_path = os.path.join(root, entry)
                            if extracted_path != local_path and os.path.exists(extracted_path):
                                shutil.move(extracted_path, local_path)
                            extracted += 1
            except zipfile.BadZipFile:
                pass

    for root, dirs, fnames in os.walk(base_path):
        if root == base_path:
            continue
        for fname in fnames:
            if fname.lower().endswith(".asc"):
                src = os.path.join(root, fname)
                dst = os.path.join(base_path, fname)
                if not os.path.exists(dst):
                    shutil.copy2(src, dst)
                    copied += 1

    print(f"  Extracted {extracted} ASC files from ZIPs, copied {copied} to Volume root")

asc_files = [os.path.join(VOLUME_PATH, f) for f in os.listdir(VOLUME_PATH) if f.lower().endswith(".asc")]
found_prefixes = set(os.path.basename(f).upper()[:2] for f in asc_files)

REQUIRED_GRID_SQUARES = ["TQ", "TL", "TF", "TG", "TM", "SE", "SK", "SP", "SU", "ST", "SX"]
missing = [gs for gs in REQUIRED_GRID_SQUARES if gs not in found_prefixes]

if not missing:
    print(f"Found {len(asc_files)} ASC files at Volume root, all required grid squares present")
else:
    print(f"Missing grid squares: {missing}. Extracting from inner ZIPs...")

    from osdatahub import OpenDataDownload
    dl = OpenDataDownload("Terrain50")
    files = dl.product_list()
    asc_file = [f for f in files if "ASCII" in f.get("format", "")][0]
    zip_path = os.path.join(VOLUME_PATH, asc_file["fileName"])

    if not os.path.exists(zip_path):
        print(f"Downloading {asc_file['fileName']} ({asc_file['size'] / 1e6:.0f} MB)...")
        dl.download(output_dir=VOLUME_PATH, file_name=asc_file["fileName"])

    data_dir = os.path.join(VOLUME_PATH, "data")
    if not os.path.isdir(data_dir):
        print("Extracting outer ZIP...")
        with zipfile.ZipFile(zip_path, "r") as outer:
            outer.extractall(VOLUME_PATH)

    ensure_asc_files(VOLUME_PATH)

    asc_files = [os.path.join(VOLUME_PATH, f) for f in os.listdir(VOLUME_PATH) if f.lower().endswith(".asc")]
    print(f"Now have {len(asc_files)} ASC files at Volume root")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build VRT and reproject to Web Mercator

# COMMAND ----------

import subprocess
import math
from concurrent.futures import ThreadPoolExecutor

vrt_path = os.path.join(LOCAL_DIR, "terrain.vrt")
reprojected_path = os.path.join(LOCAL_DIR, "terrain_3857.tif")
local_asc_dir = os.path.join(LOCAL_DIR, "asc")
os.makedirs(local_asc_dir, exist_ok=True)

# Copy ASC files to local SSD for fast metadata reads
print(f"Copying {len(asc_files)} ASC files to local disk...")
def copy_asc(src):
    dst = os.path.join(local_asc_dir, os.path.basename(src))
    if not os.path.exists(dst):
        shutil.copy2(src, dst)
    return dst

with ThreadPoolExecutor(max_workers=os.cpu_count() or 8) as pool:
    local_asc_files = list(pool.map(copy_asc, asc_files))
print(f"Copied to {local_asc_dir}")

# Build VRT from local files (fast — all metadata reads on local SSD)
vrt_path = os.path.join(LOCAL_DIR, "terrain.vrt")
print(f"Building VRT from {len(local_asc_files)} files...")
subprocess.run(
    ["gdalbuildvrt", "-a_srs", "EPSG:27700", "-overwrite", vrt_path] + local_asc_files,
    check=True,
)
print(f"VRT created: {vrt_path}")

# Check available disk space
import shutil as _shutil
total, used, free = _shutil.disk_usage("/tmp")
print(f"Disk space on /tmp: {free / 1e9:.1f} GB free of {total / 1e9:.1f} GB total")

# Reproject to EPSG:3857 as tiled GeoTIFF for efficient random access
print("Reprojecting to EPSG:3857 (tiled GeoTIFF)...")
result = subprocess.run(
    [
        "gdalwarp",
        "-overwrite",
        "-s_srs", "EPSG:27700",
        "-t_srs", "EPSG:3857",
        "-r", "bilinear",
        "-dstnodata", "-9999",
        "-of", "GTiff",
        "-co", "TILED=YES",
        "-co", "BLOCKXSIZE=512",
        "-co", "BLOCKYSIZE=512",
        "-co", "COMPRESS=LZW",
        "-multi",
        vrt_path,
        reprojected_path,
    ],
    capture_output=True,
    text=True,
)
if result.returncode != 0:
    print(f"STDERR: {result.stderr}")
    print(f"STDOUT: {result.stdout[-2000:]}")
    raise RuntimeError(f"gdalwarp failed with exit code {result.returncode}")
print(f"Reprojected: {reprojected_path}")

file_size_mb = os.path.getsize(reprojected_path) / 1e6
print(f"File size: {file_size_mb:.0f} MB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Terrain-RGB tiles

# COMMAND ----------

import rasterio
from rasterio.windows import from_bounds
import struct
import zlib
import numpy as np
from tqdm import tqdm

ORIGIN = 20037508.342789244


def tile_bounds_3857(z, x, y):
    """Return (xmin, ymin, xmax, ymax) in EPSG:3857 for an XYZ tile."""
    n = 2 ** z
    res = 2 * ORIGIN / n
    xmin = -ORIGIN + x * res
    xmax = xmin + res
    ymax = ORIGIN - y * res
    ymin = ymax - res
    return xmin, ymin, xmax, ymax


def tiles_for_extent(z, raster_bounds):
    """Return all (z, x, y) tiles at zoom z that intersect the raster extent."""
    raster_xmin, raster_ymin, raster_xmax, raster_ymax = raster_bounds
    n = 2 ** z
    res = 2 * ORIGIN / n
    x_min_tile = max(0, int((raster_xmin + ORIGIN) / res))
    x_max_tile = min(n - 1, int((raster_xmax + ORIGIN) / res))
    y_min_tile = max(0, int((ORIGIN - raster_ymax) / res))
    y_max_tile = min(n - 1, int((ORIGIN - raster_ymin) / res))
    tiles = []
    for x in range(x_min_tile, x_max_tile + 1):
        for y in range(y_min_tile, y_max_tile + 1):
            tiles.append((z, x, y))
    return tiles


def elevation_to_terrain_rgb(elevation, nodata=-9999):
    """Encode elevation array to Terrain-RGB (Mapbox encoding).
    elevation = -10000 + (R*65536 + G*256 + B) * 0.1"""
    valid = (elevation != nodata) & np.isfinite(elevation)
    val = np.zeros_like(elevation, dtype=np.int32)
    val[valid] = ((elevation[valid] + 10000) * 10).astype(np.int32)
    val = np.clip(val, 0, 256 * 256 * 256 - 1)
    r = ((val >> 16) & 0xFF).astype(np.uint8)
    g = ((val >> 8) & 0xFF).astype(np.uint8)
    b = (val & 0xFF).astype(np.uint8)
    r[~valid] = 0
    g[~valid] = 0
    b[~valid] = 0
    return r, g, b


def make_png_rgb(r, g, b, width=256, height=256):
    """Encode R, G, B uint8 arrays into a PNG."""
    raw = bytearray()
    for y in range(height):
        raw.append(0)
        for x in range(width):
            raw.extend((r[y, x], g[y, x], b[y, x]))

    def _chunk(ctype, data):
        c = ctype + data
        crc = zlib.crc32(c) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + c + struct.pack(">I", crc)

    compressed = zlib.compress(bytes(raw), 9)
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    png = b"\x89PNG\r\n\x1a\n"
    png += _chunk(b"IHDR", ihdr)
    png += _chunk(b"IDAT", compressed)
    png += _chunk(b"IEND", b"")
    return png


# Open the reprojected raster
src = rasterio.open(reprojected_path)
nodata = src.nodata or -9999

print(f"Raster extent: {src.bounds}")
print(f"Raster size: {src.width} x {src.height}, nodata={nodata}")

# Calculate all tiles to generate
all_tiles = []
for z in ZOOM_LEVELS:
    tiles = tiles_for_extent(z, (src.bounds.left, src.bounds.bottom, src.bounds.right, src.bounds.top))
    all_tiles.extend(tiles)
    print(f"  z={z}: {len(tiles)} tiles")
print(f"Total tiles to generate: {len(all_tiles)}")


def render_tile(tile_spec, dataset):
    """Render a single Terrain-RGB tile. Returns (z, x, y, png_bytes) or None."""
    z, x, y = tile_spec
    xmin, ymin, xmax, ymax = tile_bounds_3857(z, x, y)

    # Get the pixel window for this tile's geographic bounds
    window = from_bounds(xmin, ymin, xmax, ymax, dataset.transform)

    # Read and resample to 256x256 in one step — rasterio handles the mapping
    data = dataset.read(
        1,
        window=window,
        out_shape=(256, 256),
        resampling=rasterio.enums.Resampling.bilinear,
        boundless=True,       # allow reading beyond raster extent (fills with nodata)
        fill_value=nodata,
    )

    # Check if tile has any valid data
    valid = (data != nodata) & np.isfinite(data) & (data > 0)
    if not np.any(valid):
        return None

    r, g, b = elevation_to_terrain_rgb(data, nodata=nodata)
    png = make_png_rgb(r, g, b)
    return (z, x, y, png)


# Process tiles in parallel — rasterio is thread-safe for reads
from concurrent.futures import ProcessPoolExecutor, as_completed
import multiprocessing

def render_tile_worker(args):
    """Worker function that opens its own rasterio handle."""
    tile_spec, raster_path, nodata_val = args
    with rasterio.open(raster_path) as ds:
        return render_tile(tile_spec, ds)

worker_args = [(tile, reprojected_path, nodata) for tile in all_tiles]
num_workers = os.cpu_count() or 4

print(f"Rendering {len(all_tiles)} tiles using {num_workers} processes...")
results = []
with ProcessPoolExecutor(max_workers=num_workers) as pool:
    futures = {pool.submit(render_tile_worker, arg): arg for arg in worker_args}
    for future in tqdm(as_completed(futures), total=len(futures), desc="Rendering tiles"):
        result = future.result()
        if result is not None:
            results.append(result)

print(f"Rendered {len(results)} non-empty tiles out of {len(all_tiles)}")

src.close()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load tiles into Lakebase

# COMMAND ----------

# Refresh credentials
cred = w.postgres.generate_database_credential(endpoint=endpoint.name)
conninfo = f"host={host} port=5432 dbname={LAKEBASE_DB} user={pg_user} password={cred.token} sslmode=require"

with psycopg.connect(conninfo) as conn:
    conn.execute(f"""
        DROP TABLE IF EXISTS {TILES_TABLE};
        CREATE TABLE {TILES_TABLE} (
            z int NOT NULL,
            x int NOT NULL,
            y int NOT NULL,
            png bytea NOT NULL,
            PRIMARY KEY (z, x, y)
        );
    """)
    conn.commit()
    print(f"Created table {TILES_TABLE}")

BATCH_SIZE = 500
print(f"Inserting {len(results)} tiles into Lakebase...")

with psycopg.connect(conninfo) as conn:
    for i in tqdm(range(0, len(results), BATCH_SIZE), desc="Inserting"):
        batch = results[i:i + BATCH_SIZE]
        with conn.cursor() as cur:
            for z, x, y, png in batch:
                cur.execute(
                    f"INSERT INTO {TILES_TABLE} (z, x, y, png) VALUES (%s, %s, %s, %s)",
                    (z, x, y, png),
                )
        conn.commit()

with psycopg.connect(conninfo) as conn:
    row = conn.execute(f"SELECT count(*) FROM {TILES_TABLE}").fetchone()
    print(f"Loaded {row[0]} tiles into {TILES_TABLE}")
