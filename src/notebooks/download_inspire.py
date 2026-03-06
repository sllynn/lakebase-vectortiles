# Databricks notebook source
# MAGIC %md
# MAGIC # Download INSPIRE Land Parcels
# MAGIC Downloads INSPIRE polygon GML files, parses them via a custom PySpark DataSource,
# MAGIC and saves to a Delta table with geometry in Unity Catalog.

# COMMAND ----------

# MAGIC %pip install geopandas==1.1.2 beautifulsoup4==4.14.3

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/inspire"
ZIP_PATH = f"{VOLUME_PATH}/zip"
GML_PATH = f"{VOLUME_PATH}/gml"
TABLE = f"{CATALOG}.{SCHEMA}.inspire"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Volume and Schema

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.inspire")

import os
os.makedirs(ZIP_PATH, exist_ok=True)
os.makedirs(GML_PATH, exist_ok=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scrape Download Links

# COMMAND ----------

import requests
from bs4 import BeautifulSoup
from urllib.parse import urljoin

url = "https://use-land-property-data.service.gov.uk/datasets/inspire/download"
response = requests.get(url)
response.raise_for_status()

soup = BeautifulSoup(response.content, "html.parser")
zip_links = []
for link in soup.find_all("a", href=True):
    href = link["href"]
    if href.endswith(".zip"):
        zip_links.append(urljoin(url, href))

print(f"Found {len(zip_links)} .zip files")
for link in zip_links[:5]:
    print(f"  {link}")
if len(zip_links) > 5:
    print(f"  ... and {len(zip_links) - 5} more")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download ZIP Files

# COMMAND ----------

import subprocess

print(f"Downloading {len(zip_links)} files to {ZIP_PATH}...\n")

for i, zip_url in enumerate(zip_links, 1):
    filename = zip_url.split("/")[-1]
    filepath = f"{ZIP_PATH}/{filename}"

    if os.path.exists(filepath):
        print(f"[{i}/{len(zip_links)}] {filename} already exists, skipping")
        continue

    print(f"[{i}/{len(zip_links)}] Downloading {filename}...", end=" ")
    try:
        result = subprocess.run(
            ["wget", "-q", "-O", filepath, zip_url],
            capture_output=True, text=True, timeout=300,
        )
        print("done" if result.returncode == 0 else f"failed: {result.stderr}")
    except subprocess.TimeoutExpired:
        print("timeout")
    except Exception as e:
        print(f"error: {e}")

print("\nDownload complete!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extract GML Files

# COMMAND ----------

import zipfile

existing_gmls = set(os.listdir(GML_PATH)) if os.path.exists(GML_PATH) else set()

if existing_gmls:
    print(f"Found {len(existing_gmls)} existing GML files, skipping extraction")
else:
    zip_files = [f for f in os.listdir(ZIP_PATH) if f.endswith(".zip")]
    print(f"Extracting GML from {len(zip_files)} archives...\n")

    gml_count_total = 0
    for i, zip_filename in enumerate(zip_files, 1):
        print(f"[{i}/{len(zip_files)}] {zip_filename}...", end=" ")
        try:
            zip_path = os.path.join(ZIP_PATH, zip_filename)
            archive_name = os.path.splitext(zip_filename)[0]

            with zipfile.ZipFile(zip_path, "r") as zf:
                gml_count = 0
                for entry in zf.namelist():
                    if entry.lower().endswith(".gml"):
                        original = os.path.basename(entry)
                        new_name = f"{archive_name}_{original}"
                        gml_path = os.path.join(GML_PATH, new_name)

                        with open(gml_path, "wb") as f:
                            f.write(zf.read(entry))
                        gml_count += 1

                gml_count_total += gml_count
                print(f"extracted {gml_count} GML files")
        except Exception as e:
            print(f"error: {e}")

    print(f"\nTotal GML files: {gml_count_total}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Custom GML DataSource

# COMMAND ----------

import glob
from typing import Iterator

import geopandas as gpd
import pyspark.sql.datasource as SDS
import pyspark.sql.types as ST


class GMLDataSource(SDS.DataSource):
    @classmethod
    def name(cls):
        return "gml"

    def schema(self):
        return ST.StructType([
            ST.StructField("inspire_id", ST.StringType(), True),
            ST.StructField("label", ST.StringType(), True),
            ST.StructField("national_cadastral_reference", ST.StringType(), True),
            ST.StructField("valid_from", ST.StringType(), True),
            ST.StructField("begin_lifespan_version", ST.StringType(), True),
            ST.StructField("geometry_wkb", ST.BinaryType(), True),
            ST.StructField("geometry_type", ST.StringType(), True),
            ST.StructField("crs_epsg", ST.StringType(), True),
            ST.StructField("crs_name", ST.StringType(), True),
            ST.StructField("bounds_minx", ST.DoubleType(), True),
            ST.StructField("bounds_miny", ST.DoubleType(), True),
            ST.StructField("bounds_maxx", ST.DoubleType(), True),
            ST.StructField("bounds_maxy", ST.DoubleType(), True),
            ST.StructField("source_file", ST.StringType(), True),
        ])

    def reader(self, schema: ST.StructType):
        return GMLReader(self.options)


class GMLPartition(SDS.InputPartition):
    def __init__(self, file_paths: list[str]):
        self.file_paths = file_paths


class GMLReader(SDS.DataSourceReader):
    def __init__(self, options):
        self.options = options
        self.path = options.get("path")

    def partitions(self) -> list[GMLPartition]:
        if self.path.endswith(".gml"):
            gml_files = [self.path]
        else:
            gml_files = glob.glob(os.path.join(self.path, "*.gml"))
            if not gml_files:
                gml_files = glob.glob(os.path.join(self.path, "**/*.gml"), recursive=True)
        return [GMLPartition([f]) for f in gml_files]

    def read(self, partition: GMLPartition) -> Iterator:
        for gml_file in partition.file_paths:
            try:
                gdf = gpd.read_file(gml_file)

                crs_epsg = None
                crs_name = None
                if gdf.crs is not None:
                    crs_name = str(gdf.crs)
                    try:
                        crs_epsg = str(gdf.crs.to_epsg())
                    except Exception:
                        pass

                for _, row in gdf.iterrows():
                    geom = row.geometry

                    def get_attr(r, *names):
                        for n in names:
                            if n in r.index:
                                val = r[n]
                                if val is not None and str(val) != "nan":
                                    return str(val)
                        return None

                    bounds = geom.bounds if geom is not None else (None, None, None, None)

                    yield (
                        get_attr(row, "INSPIREID", "inspire_id", "inspireId"),
                        get_attr(row, "LABEL", "label"),
                        get_attr(row, "NATIONALCADASTRALREFERENCE", "nationalCadastralReference"),
                        get_attr(row, "VALIDFROM", "validFrom", "valid_from"),
                        get_attr(row, "BEGINLIFESPANVERSION", "beginLifespanVersion"),
                        geom.wkb if geom is not None else None,
                        geom.geom_type if geom is not None else None,
                        crs_epsg,
                        crs_name,
                        bounds[0],
                        bounds[1],
                        bounds[2],
                        bounds[3],
                        gml_file,
                    )
            except Exception as e:
                print(f"Error reading {gml_file}: {e}")
                continue


spark.dataSource.register(GMLDataSource)
print("GML DataSource registered")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read GML and Save to Delta with Geometry

# COMMAND ----------

import pyspark.databricks.sql.functions as DBF
import pyspark.sql.functions as F

try:
    existing_count = spark.table(TABLE).count()
except Exception:
    existing_count = 0

if existing_count > 0:
    print(f"Table {TABLE} already has {existing_count:,} rows, skipping write")
else:
    df = spark.read.format("gml").load(GML_PATH)

    df_with_geoms = (
        df
        .withColumn("geometry", DBF.st_geomfromwkb("geometry_wkb", F.lit(27700)))
    )

    df_with_geoms.write.mode("overwrite").saveAsTable(TABLE)

    count = spark.table(TABLE).count()
    print(f"Total polygons written: {count:,}")
