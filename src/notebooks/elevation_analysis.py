# Databricks notebook source
# MAGIC %md
# MAGIC # Elevation Analysis
# MAGIC Loads OS Terrain 50 elevation data into Delta using a custom PySpark
# MAGIC DataSource, then computes a Relative Elevation Model (REM) as a
# MAGIC first-approximation flood risk indicator.

# COMMAND ----------

# MAGIC %pip install psycopg[binary]==3.3.3 databricks-sdk==0.96.0 tqdm==4.67.1

# COMMAND ----------

dbutils.library.restartPython()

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
ELEVATION_TABLE = f"{CATALOG}.{SCHEMA}.elevation_points"
LAKEBASE_DB = "spatial"
LAKEBASE_TABLE = "elevation_analysis"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Custom PySpark DataSource for ASC files
# MAGIC
# MAGIC Each `.asc` file is an ESRI ASCII Grid: a small header followed by a grid of
# MAGIC elevation values. The header gives us the origin (xllcorner, yllcorner),
# MAGIC cell size and dimensions — everything we need to emit (easting, northing,
# MAGIC elevation) rows. Each file becomes one partition, so Spark reads them all
# MAGIC in parallel across the cluster.

# COMMAND ----------

from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition
from pyspark.sql.types import StructType, StructField, DoubleType
import os


class AscFilePartition(InputPartition):
    """One partition per ASC file."""
    def __init__(self, filepath: str):
        self.filepath = filepath


class AscGridDataSource(DataSource):
    """PySpark DataSource that reads ESRI ASCII Grid (.asc) files."""

    @classmethod
    def name(cls):
        return "asc_grid"

    def schema(self):
        return StructType([
            StructField("easting", DoubleType(), False),
            StructField("northing", DoubleType(), False),
            StructField("elevation", DoubleType(), False),
        ])

    def reader(self, schema: StructType):
        return AscGridReader(self.options)


class AscGridReader(DataSourceReader):
    """Reads .asc files from a directory, one partition per file."""

    def __init__(self, options):
        self.path = options.get("path", "")

    def partitions(self):
        """Each ASC file is an independent partition."""
        asc_files = [
            os.path.join(self.path, f)
            for f in os.listdir(self.path)
            if f.lower().endswith(".asc")
        ]
        return [AscFilePartition(f) for f in sorted(asc_files)]

    def read(self, partition):
        """Parse one ASC file and yield (easting, northing, elevation) tuples."""
        filepath = partition.filepath

        with open(filepath, "r") as f:
            # Parse header — typically 5 or 6 lines
            header = {}
            while True:
                pos = f.tell()
                line = f.readline()
                parts = line.strip().split()
                if len(parts) == 2 and parts[0].lower() in (
                    "ncols", "nrows", "xllcorner", "yllcorner",
                    "cellsize", "nodata_value",
                ):
                    header[parts[0].lower()] = parts[1]
                else:
                    f.seek(pos)
                    break

            ncols = int(header["ncols"])
            nrows = int(header["nrows"])
            xll = float(header["xllcorner"])
            yll = float(header["yllcorner"])
            cellsize = float(header["cellsize"])
            nodata = float(header.get("nodata_value", "-9999"))

            # Read the grid row by row (top row = northernmost)
            for row_idx in range(nrows):
                line = f.readline()
                values = line.strip().split()
                northing = yll + (nrows - 1 - row_idx) * cellsize + cellsize / 2
                for col_idx, val_str in enumerate(values):
                    val = float(val_str)
                    if val == nodata:
                        continue
                    easting = xll + col_idx * cellsize + cellsize / 2
                    yield (easting, northing, val)


# Register the data source
spark.dataSource.register(AscGridDataSource)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load elevation points into Delta

# COMMAND ----------

df = spark.read.format("asc_grid").option("path", VOLUME_PATH).load()

print(f"Partition count: {df.rdd.getNumPartitions()}")
df.printSchema()
df.show(5)

# COMMAND ----------

# Write to Delta — repartition for reasonable file sizes
(
    df
    .repartition(32)
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(ELEVATION_TABLE)
)

row_count = spark.table(ELEVATION_TABLE).count()
print(f"Loaded {row_count:,} elevation points into {ELEVATION_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compute slope and aspect
# MAGIC
# MAGIC The OS Terrain 50 grid is perfectly regular (50m spacing in EPSG:27700), so
# MAGIC each point's cardinal neighbours are at exactly ±50m. Four equi-joins on
# MAGIC exact coordinates give us the finite differences for slope and aspect.

# COMMAND ----------

from pyspark.sql import functions as F

CELLSIZE = 50.0  # metres

elev = spark.table(ELEVATION_TABLE)

# Join each point to its four cardinal neighbours
with_neighbours = (
    elev.alias("p")
    .join(
        elev.alias("e"),
        (F.col("e.easting") == F.col("p.easting") + CELLSIZE)
        & (F.col("e.northing") == F.col("p.northing")),
    )
    .join(
        elev.alias("w"),
        (F.col("w.easting") == F.col("p.easting") - CELLSIZE)
        & (F.col("w.northing") == F.col("p.northing")),
    )
    .join(
        elev.alias("n"),
        (F.col("n.easting") == F.col("p.easting"))
        & (F.col("n.northing") == F.col("p.northing") + CELLSIZE),
    )
    .join(
        elev.alias("s"),
        (F.col("s.easting") == F.col("p.easting"))
        & (F.col("s.northing") == F.col("p.northing") - CELLSIZE),
    )
)

slope_aspect = (
    with_neighbours
    .select(
        F.col("p.easting"),
        F.col("p.northing"),
        F.col("p.elevation"),
        ((F.col("e.elevation") - F.col("w.elevation")) / (2 * CELLSIZE)).alias("dzdx"),
        ((F.col("n.elevation") - F.col("s.elevation")) / (2 * CELLSIZE)).alias("dzdy"),
    )
    .withColumn(
        "slope_deg",
        F.degrees(F.atan(F.sqrt(F.col("dzdx") ** 2 + F.col("dzdy") ** 2))),
    )
    .withColumn(
        "aspect_deg",
        (F.degrees(F.atan2(-F.col("dzdx"), -F.col("dzdy"))) + 360) % 360,
    )
    .drop("dzdx", "dzdy")
)

print("Slope/aspect DataFrame defined — will materialise during save step")

# COMMAND ----------

SLOPE_TABLE = f"{CATALOG}.{SCHEMA}.elevation_slope_aspect"

(
    slope_aspect
    .repartition(64)
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SLOPE_TABLE)
)

row_count = spark.table(SLOPE_TABLE).count()
print(f"Saved {row_count:,} slope/aspect points to {SLOPE_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compute Relative Elevation Model (REM)
# MAGIC
# MAGIC For each elevation point, find the minimum elevation within a search radius
# MAGIC and compute the difference. Points at the level of the local minimum
# MAGIC (valley floor, riverbank) score ~0 = high flood risk. Elevated points score
# MAGIC higher = lower risk.
# MAGIC
# MAGIC This is a spatial self-join — each point matched against all neighbours
# MAGIC within the radius. With ~114M points and ~300 neighbours per point at 500m
# MAGIC radius, this is a genuinely large-scale computation that benefits from
# MAGIC distributed processing.

# COMMAND ----------

SEARCH_RADIUS_M = 500  # metres

elev = spark.table(ELEVATION_TABLE).select("easting", "northing", "elevation")

# Self-join: find all neighbours within the search radius
# Using a grid-based bucketing approach to avoid a full cartesian product
bucket_size = SEARCH_RADIUS_M  # bucket width in metres

elev_bucketed = (
    elev
    .withColumn("bx", F.floor(F.col("easting") / bucket_size).cast("long"))
    .withColumn("by", F.floor(F.col("northing") / bucket_size).cast("long"))
)

# Each point needs to check its own bucket and all 8 neighbours
offsets = [(-1, -1), (-1, 0), (-1, 1), (0, -1), (0, 0), (0, 1), (1, -1), (1, 0), (1, 1)]

# Explode each point into 9 bucket keys so it can be found by neighbours
elev_exploded = elev_bucketed.select(
    F.col("easting").alias("n_easting"),
    F.col("northing").alias("n_northing"),
    F.col("elevation").alias("n_elevation"),
    F.col("bx"),
    F.col("by"),
)

neighbour_dfs = []
for dx, dy in offsets:
    neighbour_dfs.append(
        elev_exploded
        .withColumn("join_bx", F.col("bx") + F.lit(dx))
        .withColumn("join_by", F.col("by") + F.lit(dy))
    )

neighbours = neighbour_dfs[0]
for ndf in neighbour_dfs[1:]:
    neighbours = neighbours.unionAll(ndf)

# Join: each point finds its neighbours via bucket keys
rem = (
    elev_bucketed.alias("p")
    .join(
        neighbours.alias("n"),
        (F.col("p.bx") == F.col("n.join_bx")) & (F.col("p.by") == F.col("n.join_by")),
    )
    # Filter to actual circular radius
    .withColumn(
        "dist_sq",
        (F.col("p.easting") - F.col("n.n_easting")) ** 2
        + (F.col("p.northing") - F.col("n.n_northing")) ** 2,
    )
    .filter(F.col("dist_sq") <= SEARCH_RADIUS_M ** 2)
    # Aggregate: min neighbour elevation per point
    .groupBy("p.easting", "p.northing", "p.elevation")
    .agg(F.min("n.n_elevation").alias("min_neighbour_elevation"))
    .withColumn("rem", F.col("elevation") - F.col("min_neighbour_elevation"))
)

print("REM DataFrame defined — will materialise during save step")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save REM results

# COMMAND ----------

REM_TABLE = f"{CATALOG}.{SCHEMA}.elevation_rem"

# Join REM with slope/aspect for a single combined output
slope_df = spark.table(SLOPE_TABLE)

combined = (
    rem
    .join(
        slope_df.select("easting", "northing", "slope_deg", "aspect_deg"),
        on=["easting", "northing"],
        how="left",
    )
    .select(
        "easting", "northing", "elevation",
        "min_neighbour_elevation", "rem",
        "slope_deg", "aspect_deg",
    )
)

(
    combined
    .repartition(64)
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(REM_TABLE)
)

row_count = spark.table(REM_TABLE).count()
print(f"Saved {row_count:,} points to {REM_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary statistics

# COMMAND ----------

rem_df = spark.table(REM_TABLE)

rem_df.select(
    F.count("*").alias("total_points"),
    F.round(F.min("elevation"), 1).alias("min_elev"),
    F.round(F.max("elevation"), 1).alias("max_elev"),
    F.round(F.avg("elevation"), 1).alias("mean_elev"),
    F.round(F.min("rem"), 1).alias("min_rem"),
    F.round(F.max("rem"), 1).alias("max_rem"),
    F.round(F.avg("rem"), 1).alias("mean_rem"),
    F.round(F.avg("slope_deg"), 1).alias("mean_slope"),
    F.round(F.max("slope_deg"), 1).alias("max_slope"),
    F.round(F.percentile_approx("rem", 0.1), 1).alias("rem_p10"),
    F.round(F.percentile_approx("rem", 0.5), 1).alias("rem_p50"),
    F.round(F.percentile_approx("rem", 0.9), 1).alias("rem_p90"),
).show(truncate=False)

# Points with REM < 2m — potential flood risk areas
flood_risk_count = rem_df.filter(F.col("rem") < 2.0).count()
total = rem_df.count()
print(f"Points with REM < 2m (potential flood risk): {flood_risk_count:,} ({100*flood_risk_count/total:.1f}%)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sync results to Lakebase
# MAGIC
# MAGIC Write results via Spark JDBC (distributed from workers), then add a PostGIS
# MAGIC geometry column with spatial index for on-demand parcel queries.
# MAGIC
# MAGIC **Note**: When `postgres.create_synced_table` lands in the Databricks SDK,
# MAGIC this section should be replaced with a proper synced table.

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
    raise RuntimeError(f"No Lakebase role found for user {my_id}")

host = endpoint.status.hosts.host
cred = w.postgres.generate_database_credential(endpoint=endpoint.name)

jdbc_url = f"jdbc:postgresql://{host}:5432/{LAKEBASE_DB}?sslmode=require"
pg_properties = {
    "user": pg_user,
    "password": cred.token,
    "driver": "org.postgresql.Driver",
}
conninfo = f"host={host} port=5432 dbname={LAKEBASE_DB} user={pg_user} password={cred.token} sslmode=require"

with psycopg.connect(conninfo) as conn:
    conn.execute("SELECT 1")
    print(f"Lakebase connection OK (user={pg_user})")

# COMMAND ----------

# Write to Lakebase via Spark JDBC (distributed from workers)
STAGING_TABLE = "elevation_staging"

rem_df = spark.table(REM_TABLE)
total = rem_df.count()
print(f"Writing {total:,} rows to {STAGING_TABLE} via JDBC...")

rem_df.write.jdbc(jdbc_url, STAGING_TABLE, mode="overwrite", properties=pg_properties)
print("JDBC write complete")

# COMMAND ----------

# Create final table with PostGIS geometry + spatial index
with psycopg.connect(conninfo) as conn:
    conn.execute(f"DROP TABLE IF EXISTS {LAKEBASE_TABLE};")
    conn.execute(f"""
        CREATE TABLE {LAKEBASE_TABLE} AS
        SELECT
            easting, northing, elevation,
            min_neighbour_elevation, rem,
            slope_deg, aspect_deg,
            ST_SetSRID(ST_MakePoint(easting, northing), 27700) AS geom
        FROM {STAGING_TABLE};
    """)
    conn.execute(f"""
        CREATE INDEX idx_{LAKEBASE_TABLE}_geom
        ON {LAKEBASE_TABLE} USING GIST (geom);
    """)
    conn.commit()

    count = conn.execute(f"SELECT count(*) FROM {LAKEBASE_TABLE}").fetchone()
    print(f"Created {LAKEBASE_TABLE}: {count[0]:,} rows with spatial index")

# COMMAND ----------

# Cleanup staging table and verify
with psycopg.connect(conninfo) as conn:
    conn.execute(f"DROP TABLE IF EXISTS {STAGING_TABLE};")
    conn.commit()
    print(f"Dropped staging table {STAGING_TABLE}")

    row = conn.execute(f"""
        SELECT avg(elevation), avg(rem), avg(slope_deg)
        FROM {LAKEBASE_TABLE}
    """).fetchone()
    print(f"Averages — elevation: {row[0]:.1f}m, REM: {row[1]:.1f}m, slope: {row[2]:.1f}°")
