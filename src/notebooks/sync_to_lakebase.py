# Databricks notebook source
# MAGIC %md
# MAGIC # Sync INSPIRE Data to Lakebase
# MAGIC Creates a synced table from the Delta table to Lakebase, then runs a
# MAGIC post-sync step to create a PostGIS geometry column with spatial index.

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
TARGET_TABLE = "parcels"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Synced Table

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.database import SyncedDatabaseTable, SyncedTableSpec

w = WorkspaceClient()

# Find the Lakebase project and database
projects = list(w.postgres.list_projects())
project = [p for p in projects if p.name.endswith(f"/{LAKEBASE_PROJECT_ID}")][0]
branches = list(w.postgres.list_branches(parent=project.name))
branch = branches[0]

# Find the Lakebase database resource
databases = list(w.postgres.list_databases(parent=branch.name))
db = [d for d in databases if d.status.postgres_database == LAKEBASE_DB][0]
print(f"Found database: {db.name}")

# Create synced table from Delta to Lakebase
# This syncs all columns EXCEPT geometry (which isn't supported by sync)
synced_table_name = f"{db.name}/syncedTables/{TARGET_TABLE}"
try:
    w.database.create_synced_database_table(
        synced_table=SyncedDatabaseTable(
            name=synced_table_name,
            database_instance_name=db.name,
            spec=SyncedTableSpec(
                source_table_full_name=SOURCE_TABLE,
            ),
        )
    )
    print(f"Synced table created: {SOURCE_TABLE} -> {LAKEBASE_DB}.{TARGET_TABLE}")
except Exception as e:
    if "already exists" in str(e).lower():
        print(f"Synced table already exists")
    else:
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Post-Sync: Create PostGIS Geometry Table
# MAGIC Synced tables don't support GEOMETRY/GEOGRAPHY types, so we create a
# MAGIC separate table with a proper PostGIS geometry column and spatial index.

# COMMAND ----------

import psycopg

endpoints = list(w.postgres.list_endpoints(parent=branch.name))
endpoint = endpoints[0]
roles = list(w.postgres.list_roles(parent=branch.name))
role = roles[0]

host = endpoint.status.hosts.host
pg_user = role.status.postgres_role
cred = w.postgres.generate_database_credential(endpoint=endpoint.name)

conninfo = (
    f"host={host} port=5432 "
    f"dbname={LAKEBASE_DB} "
    f"user={pg_user} password={cred.token} "
    f"sslmode=require"
)

with psycopg.connect(conninfo) as conn:
    # The synced table has the WKB geometry and metadata columns.
    # Create a new table with a proper PostGIS geometry column.
    # Source CRS is EPSG:27700 (British National Grid), we transform to 4326 for tiles.
    conn.execute(f"""
        DROP TABLE IF EXISTS {TARGET_TABLE}_geo;
    """)
    conn.execute(f"""
        CREATE TABLE {TARGET_TABLE}_geo (
            inspire_id TEXT,
            inspireid TEXT,
            label TEXT,
            national_cadastral_reference TEXT,
            valid_from TEXT,
            begin_lifespan_version TEXT,
            geom GEOMETRY(Geometry, 4326)
        );
    """)
    conn.execute(f"""
        INSERT INTO {TARGET_TABLE}_geo (
            inspire_id, inspireid, label,
            national_cadastral_reference, valid_from,
            begin_lifespan_version, geom
        )
        SELECT
            inspire_id,
            inspire_id AS inspireid,
            label,
            national_cadastral_reference,
            valid_from,
            begin_lifespan_version,
            ST_Transform(ST_SetSRID(ST_GeomFromWKB(geometry_wkb), 27700), 4326)
        FROM {TARGET_TABLE}
        WHERE geometry_wkb IS NOT NULL;
    """)

    # Create spatial index
    conn.execute(f"""
        CREATE INDEX IF NOT EXISTS {TARGET_TABLE}_geo_geom_idx
        ON {TARGET_TABLE}_geo USING GIST (geom);
    """)
    conn.commit()

    count = conn.execute(f"SELECT count(*) FROM {TARGET_TABLE}_geo").fetchone()
    print(f"Created {TARGET_TABLE}_geo with {count[0]:,} rows and spatial index")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify

# COMMAND ----------

with psycopg.connect(conninfo) as conn:
    # Test a simple tile query
    row = conn.execute(f"""
        SELECT ST_AsText(geom), inspireid
        FROM {TARGET_TABLE}_geo
        LIMIT 3;
    """).fetchall()
    for r in row:
        print(f"  {r[1]}: {r[0][:80]}...")

    # Test MVT generation
    mvt = conn.execute(f"""
        WITH bounds AS (
            SELECT ST_MakeEnvelope(-2, 51, -1, 52, 4326) AS geom
        ),
        mvtgeom AS (
            SELECT ST_AsMVTGeom(t.geom, bounds.geom, 4096, 64, true) AS geom,
                   t.inspireid
            FROM {TARGET_TABLE}_geo t, bounds
            WHERE t.geom && bounds.geom
            LIMIT 1000
        )
        SELECT length(ST_AsMVT(mvtgeom.*, 'parcels', 4096, 'geom')) FROM mvtgeom;
    """).fetchone()
    print(f"\nTest MVT tile size: {mvt[0]} bytes")
