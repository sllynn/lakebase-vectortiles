# Databricks notebook source
# MAGIC %md
# MAGIC # Sync INSPIRE Data to Lakebase
# MAGIC Writes INSPIRE polygons from Delta to Lakebase via Spark JDBC,
# MAGIC then creates a PostGIS geometry column with spatial index.

# COMMAND ----------

# MAGIC %pip install databricks-sdk==0.96.0 psycopg[binary]==3.3.3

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

SOURCE_TABLE = f"{CATALOG}.{SCHEMA}.inspire"
LAKEBASE_DB = "spatial"
STAGING_TABLE = "parcels_staging"
TARGET_TABLE = "parcels_geo"

print(f"Source: {SOURCE_TABLE}")
print(f"Target: {LAKEBASE_DB}.{TARGET_TABLE}")
print(f"Lakebase project: {LAKEBASE_PROJECT_ID}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Get Lakebase Connection Details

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
role = roles[0]

host = endpoint.status.hosts.host
pg_user = role.status.postgres_role
cred = w.postgres.generate_database_credential(endpoint=endpoint.name)

jdbc_url = f"jdbc:postgresql://{host}:5432/{LAKEBASE_DB}?sslmode=require"
pg_properties = {
    "user": pg_user,
    "password": cred.token,
    "driver": "org.postgresql.Driver",
}

conninfo = (
    f"host={host} port=5432 "
    f"dbname={LAKEBASE_DB} "
    f"user={pg_user} password={cred.token} "
    f"sslmode=require"
)

with psycopg.connect(conninfo) as conn:
    conn.execute("CREATE EXTENSION IF NOT EXISTS postgis;")
    conn.commit()
    print("PostGIS extension enabled")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Lakebase via Spark JDBC
# MAGIC Push all columns including geometry_wkb as raw bytes. This uses Spark's
# MAGIC distributed JDBC writer so data flows from workers, not through the driver.

# COMMAND ----------

df = spark.table(SOURCE_TABLE)

# Select only the columns we need (drop the UC geometry column which JDBC can't handle)
df_to_write = df.select(
    "inspire_id", "label", "national_cadastral_reference",
    "valid_from", "begin_lifespan_version", "geometry_wkb"
)

total = df_to_write.count()
print(f"Writing {total:,} rows to {STAGING_TABLE} via JDBC...")

df_to_write.write \
    .jdbc(jdbc_url, STAGING_TABLE, mode="overwrite", properties=pg_properties)

print(f"JDBC write complete")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create PostGIS Geometry Table
# MAGIC Transform WKB from EPSG:27700 (BNG) to EPSG:4326 (WGS84) and create spatial index.
# MAGIC This runs entirely in PostGIS — no data pulled to the driver.

# COMMAND ----------

with psycopg.connect(conninfo) as conn:
    conn.execute(f"DROP TABLE IF EXISTS {TARGET_TABLE};")
    conn.execute(f"""
        CREATE TABLE {TARGET_TABLE} AS
        SELECT
            inspire_id,
            label,
            national_cadastral_reference,
            valid_from,
            begin_lifespan_version,
            ST_Transform(ST_SetSRID(ST_GeomFromWKB(geometry_wkb), 27700), 4326) AS geom
        FROM {STAGING_TABLE}
        WHERE geometry_wkb IS NOT NULL;
    """)

    conn.execute(f"""
        CREATE INDEX {TARGET_TABLE}_geom_idx
        ON {TARGET_TABLE} USING GIST (geom);
    """)
    conn.commit()

    count = conn.execute(f"SELECT count(*) FROM {TARGET_TABLE}").fetchone()
    print(f"Created {TARGET_TABLE}: {count[0]:,} rows with spatial index")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cleanup and Verify

# COMMAND ----------

with psycopg.connect(conninfo) as conn:
    # Drop staging table
    conn.execute(f"DROP TABLE IF EXISTS {STAGING_TABLE};")
    conn.commit()
    print(f"Dropped staging table {STAGING_TABLE}")

    # Verify
    rows = conn.execute(f"""
        SELECT ST_AsText(geom), inspire_id
        FROM {TARGET_TABLE}
        LIMIT 3;
    """).fetchall()
    for r in rows:
        print(f"  {r[1]}: {r[0][:80]}...")

    mvt = conn.execute(f"""
        WITH bounds AS (
            SELECT ST_MakeEnvelope(-2, 51, -1, 52, 4326) AS geom
        ),
        mvtgeom AS (
            SELECT ST_AsMVTGeom(t.geom, bounds.geom, 4096, 64, true) AS geom,
                   t.inspire_id
            FROM {TARGET_TABLE} t, bounds
            WHERE t.geom && bounds.geom
            LIMIT 1000
        )
        SELECT length(ST_AsMVT(mvtgeom.*, 'parcels', 4096, 'geom')) FROM mvtgeom;
    """).fetchone()
    print(f"\nTest MVT tile size: {mvt[0]} bytes")
