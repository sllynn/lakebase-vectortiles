import math
import os
import threading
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
        pool = ConnectionPool(
            conninfo,
            min_size=1,
            max_size=4,
            timeout=5,
            kwargs={"options": "-c statement_timeout=10000"},
        )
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
        SELECT ST_MakeEnvelope(%s, %s, %s, %s, 4326) AS envelope,
               (%s - %s) / 4096.0 AS tolerance,
               %s::float AS vw_factor
    ),
    mvtgeom AS (
        SELECT ST_AsMVTGeom(
            ST_SimplifyVW(t.geom, power(bounds.tolerance, 2) * bounds.vw_factor),
            bounds.envelope,
            4096, 64, true
        ) AS geom,
        t.inspire_id
        FROM {table} t, bounds
        WHERE t.geom && bounds.envelope
        LIMIT 50000
    )
    SELECT ST_AsMVT(mvtgeom.*, 'parcels', 4096, 'geom') FROM mvtgeom;
""")


# ---------------------------------------------------------------------------
# Coalescing tile cache: concurrent requests for the same tile share one DB
# query instead of each hitting Lakebase independently.
# ---------------------------------------------------------------------------
TILE_CACHE_MAX = 2048
_tile_cache: dict[tuple, bytes] = {}
_tile_cache_order: list[tuple] = []  # insertion order for eviction
_pending: dict[tuple, tuple[threading.Event, list]] = {}
_lock = threading.Lock()
_cache_hits = 0
_cache_misses = 0
_coalesced = 0


def _query_tile_from_db(z: int, x: int, y: int, vw_factor: float) -> bytes:
    """Run the actual PostGIS query."""
    xmin, ymin, xmax, ymax = _tile_bbox(z, x, y)
    query = MVT_QUERY.format(table=psycopg.sql.Identifier(LAKEBASE_TABLE))
    with pool.connection() as conn:
        row = conn.execute(query, (xmin, ymin, xmax, ymax, xmax, xmin, vw_factor)).fetchone()
    return row[0] if row and row[0] else b""


def _fetch_tile(z: int, x: int, y: int, vw_factor: float) -> bytes:
    """Fetch a tile with caching and request coalescing."""
    global _cache_hits, _cache_misses, _coalesced
    key = (z, x, y, vw_factor)

    # Fast path: already cached
    cached = _tile_cache.get(key)
    if cached is not None:
        _cache_hits += 1
        return cached

    with _lock:
        # Double-check after acquiring lock
        cached = _tile_cache.get(key)
        if cached is not None:
            _cache_hits += 1
            return cached

        if key in _pending:
            # Another thread is already fetching this tile — wait for it
            event, holder = _pending[key]
            _coalesced += 1
            is_fetcher = False
        else:
            # We're the first — register ourselves as the fetcher
            event = threading.Event()
            holder = [None]  # shared slot for the result
            _pending[key] = (event, holder)
            _cache_misses += 1
            is_fetcher = True

    if is_fetcher:
        try:
            data = _query_tile_from_db(z, x, y, vw_factor)
            holder[0] = data
            # Store in cache, evict oldest if full
            if len(_tile_cache) >= TILE_CACHE_MAX:
                oldest = _tile_cache_order.pop(0)
                _tile_cache.pop(oldest, None)
            _tile_cache[key] = data
            _tile_cache_order.append(key)
        except Exception as exc:
            holder[0] = exc
        finally:
            with _lock:
                _pending.pop(key, None)
            event.set()
    else:
        event.wait(timeout=15)

    result = holder[0]
    if isinstance(result, Exception):
        raise result
    return result if result is not None else b""


@app.get("/api/tiles/{z}/{x}/{y}.pbf")
async def get_tile(z: int, x: int, y: int, vw: float = 5000.0):
    """Vector tile endpoint backed by PostGIS st_asmvt."""
    if pool is None:
        return Response(
            content=b"",
            media_type="application/vnd.mapbox-vector-tile",
            status_code=204,
        )

    try:
        tile_data = _fetch_tile(z, x, y, vw)
    except Exception as e:
        print(f"Tile query error z={z} x={x} y={y}: {e}")
        return Response(content=b"", media_type="application/vnd.mapbox-vector-tile", status_code=500)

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
    return {
        "status": "ok",
        "lakebase": connected,
        "tile_cache": {
            "hits": _cache_hits,
            "misses": _cache_misses,
            "coalesced": _coalesced,
            "size": len(_tile_cache),
        },
    }


# Serve frontend static files — must be last so it doesn't shadow API routes
if STATIC_DIR.exists():
    app.mount("/", StaticFiles(directory=str(STATIC_DIR), html=True), name="static")
