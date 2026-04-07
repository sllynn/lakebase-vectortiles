# Databricks notebook source
# MAGIC %md
# MAGIC # Sync INSPIRE Data to Lakebase
# MAGIC Creates an EWKB view of the INSPIRE polygons, syncs it to Lakebase via
# MAGIC a synced table, then creates a PostGIS geometry table with spatial indexes.

# COMMAND ----------

# MAGIC %pip install git+https://github.com/databricks/databricks-sdk-py.git --force-reinstall psycopg[binary]==3.3.3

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
EWKB_VIEW = f"{CATALOG}.{SCHEMA}.inspire_ewkb"
SYNCED_TABLE = f"{CATALOG}.{SCHEMA}.polygon_sync"
LAKEBASE_DB = "spatial"
TARGET_TABLE = "parcels_geo"

print(f"Source: {SOURCE_TABLE}")
print(f"EWKB view: {EWKB_VIEW}")
print(f"Synced table: {SYNCED_TABLE}")
print(f"Target: {LAKEBASE_DB}.{TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create EWKB View
# MAGIC Synced tables don't support GEOMETRY columns, so we convert to EWKB binary
# MAGIC in both EPSG:4326 and EPSG:27700 projections.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE VIEW {EWKB_VIEW} AS
    SELECT
        inspire_id,
        label,
        national_cadastral_reference,
        valid_from,
        begin_lifespan_version,
        geom_ewkb_4326,
        geom_ewkb_27700
    FROM (
        SELECT
            *,
            st_asewkb(st_transform(geometry, 4326)) AS geom_ewkb_4326,
            st_asewkb(geometry) AS geom_ewkb_27700,
            ROW_NUMBER() OVER (PARTITION BY inspire_id ORDER BY begin_lifespan_version DESC) AS rn
        FROM {SOURCE_TABLE}
    )
    WHERE rn = 1
""")

count = spark.table(EWKB_VIEW).count()
print(f"Created EWKB view: {count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create or Trigger Synced Table
# MAGIC Uses the Databricks SDK `postgres` service to sync the EWKB view to Lakebase.

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.postgres import (
    SyncedTable,
    SyncedTableSyncedTableSpec,
    SyncedTableSyncedTableSpecSyncedTableSchedulingPolicy,
)

w = WorkspaceClient()

PROJECT = LAKEBASE_PROJECT_ID
BRANCH = "production"

SYNCED_TABLE_RESOURCE_NAME = f"synced_tables/{SYNCED_TABLE}"

try:
    existing = w.postgres.get_synced_table(name=SYNCED_TABLE_RESOURCE_NAME)
    print(f"Synced table already exists: {existing.name}")
    # Trigger a refresh
    pipeline_id = existing.status.pipeline_id if existing.status else None
    if pipeline_id:
        print(f"Triggering sync pipeline {pipeline_id}...")
        w.pipelines.start_update(pipeline_id=pipeline_id)
    else:
        print("No pipeline ID found — sync may not be active yet")
except Exception as e:
    if "NOT_FOUND" in str(e) or "does not exist" in str(e).lower():
        print("Creating synced table...")
        table = SyncedTable(
            spec=SyncedTableSyncedTableSpec(
                branch=f"projects/{PROJECT}/branches/{BRANCH}",
                project=f"projects/{PROJECT}",
                create_database_objects_if_missing=True,
                postgres_database=LAKEBASE_DB,
                primary_key_columns=["inspire_id"],
                scheduling_policy=SyncedTableSyncedTableSpecSyncedTableSchedulingPolicy.SNAPSHOT,
                source_table_full_name=EWKB_VIEW,
            ),
        )
        op = w.postgres.create_synced_table(
            synced_table=table,
            synced_table_id=SYNCED_TABLE,
        )
        print(f"Waiting for synced table creation...")
        result = op.wait()
        print(f"Created synced table: {result.name}")
    else:
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Wait for Sync

# COMMAND ----------

import time

st = w.postgres.get_synced_table(name=SYNCED_TABLE_RESOURCE_NAME)
pipeline_id = st.status.pipeline_id if st.status else None

if pipeline_id:
    print(f"Waiting for sync pipeline {pipeline_id}...")
    for _ in range(60):
        st = w.postgres.get_synced_table(name=SYNCED_TABLE_RESOURCE_NAME)
        status = st.status
        state = status.detailed_state if status else None
        print(f"  state: {state}")
        if status and status.last_sync_time:
            print(f"Sync complete at {status.last_sync_time}")
            break
        time.sleep(30)
    else:
        print("Warning: sync did not complete within 30 minutes")
else:
    print("No pipeline — creation wait already completed the initial sync")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create PostGIS Geometry Table
# MAGIC The synced table delivers EWKB as BYTEA. Convert to PostGIS geometry
# MAGIC columns with spatial indexes.

# COMMAND ----------

import psycopg

projects = list(w.postgres.list_projects())
project = [p for p in projects if p.name.endswith(f"/{PROJECT}")][0]
branches = list(w.postgres.list_branches(parent=project.name))
branch = branches[0]
endpoints = list(w.postgres.list_endpoints(parent=branch.name))
endpoint = endpoints[0]

host = endpoint.status.hosts.host

# Use the current user's role
me = w.current_user.me()
my_id = me.user_name
roles = list(w.postgres.list_roles(parent=branch.name))
pg_user = None
for role in roles:
    if role.status and role.status.postgres_role == my_id:
        pg_user = role.status.postgres_role
        break
if pg_user is None:
    raise RuntimeError(f"No Lakebase role found for user {my_id}")

def get_conninfo():
    """Build conninfo with a fresh credential (tokens expire after 1 hour)."""
    fresh = w.postgres.generate_database_credential(endpoint=endpoint.name)
    return (
        f"host={host} port=5432 "
        f"dbname={LAKEBASE_DB} "
        f"user={pg_user} password={fresh.token} "
        f"sslmode=require"
    )

# The synced table lands in a schema matching the UC schema name
SYNCED_PG_SCHEMA = SCHEMA
SYNCED_PG_TABLE = SYNCED_TABLE.split(".")[-1]

with psycopg.connect(get_conninfo()) as conn:
    conn.execute("CREATE EXTENSION IF NOT EXISTS postgis;")

    conn.execute(f"DROP TABLE IF EXISTS {TARGET_TABLE};")
    conn.execute(f"""
        CREATE TABLE {TARGET_TABLE} AS
        SELECT
            inspire_id,
            label,
            national_cadastral_reference,
            valid_from,
            begin_lifespan_version,
            ST_SetSRID(ST_GeomFromEWKB(geom_ewkb_27700), 27700) AS geom_27700,
            ST_SetSRID(ST_GeomFromEWKB(geom_ewkb_4326), 4326) AS geom
        FROM {SYNCED_PG_SCHEMA}.{SYNCED_PG_TABLE}
        WHERE geom_ewkb_4326 IS NOT NULL;
    """)

    conn.execute(f"""
        CREATE INDEX {TARGET_TABLE}_inspire_id_idx
        ON {TARGET_TABLE} (inspire_id);
    """)
    conn.execute(f"""
        CREATE INDEX {TARGET_TABLE}_geom_idx
        ON {TARGET_TABLE} USING GIST (geom);
    """)
    conn.execute(f"""
        CREATE INDEX {TARGET_TABLE}_geom_27700_idx
        ON {TARGET_TABLE} USING GIST (geom_27700);
    """)
    conn.commit()

    count = conn.execute(f"SELECT count(*) FROM {TARGET_TABLE}").fetchone()
    print(f"Created {TARGET_TABLE}: {count[0]:,} rows with spatial indexes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify

# COMMAND ----------

with psycopg.connect(get_conninfo()) as conn:
    rows = conn.execute(f"""
        SELECT inspire_id, ST_AsText(geom), ST_SRID(geom_27700)
        FROM {TARGET_TABLE}
        LIMIT 3;
    """).fetchall()
    for r in rows:
        print(f"  {r[0]}: SRID 27700={r[2]}, {r[1][:80]}...")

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
