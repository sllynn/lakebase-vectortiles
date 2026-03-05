import math
import os
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
from psycopg_pool import ConnectionPool
from fastapi import FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

STATIC_DIR = Path(__file__).parent / "static"

# Lakebase connection settings — set via env or databricks SDK
LAKEBASE_HOST = os.environ.get("LAKEBASE_HOST", "")
LAKEBASE_DATABASE = os.environ.get("LAKEBASE_DATABASE", "spatial")
LAKEBASE_TABLE = os.environ.get("LAKEBASE_TABLE", "parcels_geo")

pool: ConnectionPool | None = None


def _get_conninfo() -> str:
    """Build connection string, using Databricks SDK for credentials."""
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()

    # Find the project and endpoint
    projects = list(w.postgres.list_projects())
    project = projects[0]
    branches = list(w.postgres.list_branches(parent=project.name))
    branch = branches[0]
    endpoints = list(w.postgres.list_endpoints(parent=branch.name))
    endpoint = endpoints[0]

    # Determine our identity to find the matching Lakebase role.
    # For a service principal, w.config.is_service_principal is True
    # and the SP's client_id matches the postgres_role.
    if getattr(w.config, "is_service_principal", False):
        my_id = w.config.client_id
    else:
        me = w.current_user.me()
        my_id = me.user_name

    # Find the role matching our identity
    roles = list(w.postgres.list_roles(parent=branch.name))
    pg_user = None
    for role in roles:
        if role.status and role.status.postgres_role == my_id:
            pg_user = role.status.postgres_role
            break
    if pg_user is None:
        pg_user = roles[0].status.postgres_role

    host = LAKEBASE_HOST or endpoint.status.hosts.host
    cred = w.postgres.generate_database_credential(endpoint=endpoint.name)

    return (
        f"host={host} port=5432 "
        f"dbname={LAKEBASE_DATABASE} "
        f"user={pg_user} password={cred.token} "
        f"sslmode=require"
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    try:
        conninfo = _get_conninfo()
        pool = ConnectionPool(conninfo, min_size=1, max_size=4)
        pool.open()
        print("Connected to Lakebase")
    except Exception as e:
        print(f"Warning: Could not connect to Lakebase: {e}")
        print("Tile endpoint will return empty tiles")
        pool = None
    yield
    if pool:
        pool.close()


app = FastAPI(title="Land Parcels Tile Server", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def _tile_bbox(z: int, x: int, y: int) -> tuple[float, float, float, float]:
    """Convert tile coordinates to EPSG:4326 bounding box."""
    n = 2**z

    def lon(x):
        return x / n * 360.0 - 180.0

    def lat(y):
        lat_rad = math.atan(math.sinh(math.pi * (1 - 2 * y / n)))
        return math.degrees(lat_rad)

    return (lon(x), lat(y + 1), lon(x + 1), lat(y))


MVT_QUERY = psycopg.sql.SQL("""
    WITH bounds AS (
        SELECT ST_MakeEnvelope(%s, %s, %s, %s, 4326) AS geom
    ),
    mvtgeom AS (
        SELECT ST_AsMVTGeom(
            t.geom,
            bounds.geom,
            4096, 64, true
        ) AS geom,
        t.inspireid
        FROM {table} t, bounds
        WHERE t.geom && bounds.geom
          AND ST_Intersects(t.geom, bounds.geom)
    )
    SELECT ST_AsMVT(mvtgeom.*, 'parcels', 4096, 'geom') FROM mvtgeom;
""")


@app.get("/api/tiles/{z}/{x}/{y}.pbf")
async def get_tile(z: int, x: int, y: int):
    """Vector tile endpoint backed by PostGIS st_asmvt."""
    if pool is None:
        return Response(
            content=b"",
            media_type="application/vnd.mapbox-vector-tile",
            status_code=204,
        )

    xmin, ymin, xmax, ymax = _tile_bbox(z, x, y)
    query = MVT_QUERY.format(table=psycopg.sql.Identifier(LAKEBASE_TABLE))

    with pool.connection() as conn:
        row = conn.execute(query, (xmin, ymin, xmax, ymax)).fetchone()

    tile_data = row[0] if row and row[0] else b""
    return Response(
        content=tile_data,
        media_type="application/vnd.mapbox-vector-tile",
        headers={
            "Cache-Control": "public, max-age=3600",
            "Access-Control-Allow-Origin": "*",
        },
    )


@app.get("/api/health")
async def health():
    connected = pool is not None
    return {"status": "ok", "lakebase": connected}


# Serve frontend static files — must be last so it doesn't shadow API routes
if STATIC_DIR.exists():
    app.mount("/", StaticFiles(directory=str(STATIC_DIR), html=True), name="static")
