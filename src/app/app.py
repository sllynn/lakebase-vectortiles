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
from databricks.sdk import WorkspaceClient

STATIC_DIR = Path(__file__).parent / "static"

# Lakebase connection settings — PGHOST/PGDATABASE/PGUSER/PGSSLMODE injected
# by the app resource binding when deployed; fall back to env vars or SDK
# discovery for local dev.
LAKEBASE_TABLE = os.environ.get("LAKEBASE_TABLE", "parcels_geo")

# Endpoint name for credential generation — set via env var (preferred) or
# discovered at startup via SDK.
_endpoint_name: str = os.environ.get("ENDPOINT_NAME", "")

w = WorkspaceClient()


class OAuthConnection(psycopg.Connection):
    """Connection subclass that generates a fresh Lakebase OAuth credential
    each time the pool opens a new connection, solving token expiry."""

    @classmethod
    def connect(cls, conninfo="", **kwargs):
        cred = w.postgres.generate_database_credential(endpoint=_endpoint_name)
        kwargs["password"] = cred.token
        return super().connect(conninfo, **kwargs)


def _discover_lakebase() -> tuple[str, str, str]:
    """Discover Lakebase endpoint info via SDK. Returns (host, endpoint_name, pg_user).

    Only used when PGHOST/ENDPOINT_NAME env vars aren't set (local dev).
    """
    projects = list(w.postgres.list_projects())
    project = projects[0]
    branches = list(w.postgres.list_branches(parent=project.name))
    branch = branches[0]
    endpoints = list(w.postgres.list_endpoints(parent=branch.name))
    endpoint = endpoints[0]

    host = endpoint.status.hosts.host

    if getattr(w.config, "is_service_principal", False):
        my_id = w.config.client_id
    else:
        me = w.current_user.me()
        my_id = me.user_name

    roles = list(w.postgres.list_roles(parent=branch.name))
    pg_user = None
    for role in roles:
        if role.status and role.status.postgres_role == my_id:
            pg_user = role.status.postgres_role
            break
    if pg_user is None:
        pg_user = roles[0].status.postgres_role

    return host, endpoint.name, pg_user


pool: ConnectionPool | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool, _endpoint_name, ELEVATION_TABLE
    try:
        # Prefer injected env vars from the Lakebase resource binding;
        # fall back to SDK discovery for local dev.
        pg_host = os.environ.get("PGHOST", "")
        pg_user = os.environ.get("PGUSER", "")
        pg_database = os.environ.get("PGDATABASE", os.environ.get("LAKEBASE_DATABASE", "spatial"))
        pg_sslmode = os.environ.get("PGSSLMODE", "require")
        pg_port = os.environ.get("PGPORT", "5432")

        if not pg_host or not _endpoint_name:
            print("PGHOST or ENDPOINT_NAME not set, discovering via SDK...")
            host, endpoint_name, user = _discover_lakebase()
            pg_host = pg_host or host
            _endpoint_name = _endpoint_name or endpoint_name
            pg_user = pg_user or user

        conninfo = (
            f"host={pg_host} port={pg_port} "
            f"dbname={pg_database} user={pg_user} "
            f"sslmode={pg_sslmode}"
        )

        pool = ConnectionPool(
            conninfo,
            connection_class=OAuthConnection,
            min_size=1,
            max_size=4,
            timeout=5,
            kwargs={"options": "-c statement_timeout=60000"},
        )
        pool.open()
        print(f"Connected to Lakebase as {pg_user} @ {pg_host}")

        # Auto-detect elevation table if not configured
        if not ELEVATION_TABLE:
            with pool.connection() as conn:
                rows = conn.execute(
                    "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
                    "AND tablename LIKE '%elevation%' OR tablename LIKE '%rem%' "
                    "ORDER BY tablename"
                ).fetchall()
                tables = [r[0] for r in rows]
                print(f"Candidate elevation tables: {tables}")
                all_tables = conn.execute(
                    "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename"
                ).fetchall()
                print(f"All public tables: {[r[0] for r in all_tables]}")
                if tables:
                    ELEVATION_TABLE = tables[0]
                    print(f"Auto-detected elevation table: {ELEVATION_TABLE}")
                else:
                    print("Warning: No elevation table found")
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


TERRAIN_TILE_QUERY = "SELECT png FROM terrain_tiles WHERE z = %s AND x = %s AND y = %s"


def _query_terrain_tile(z: int, x: int, y: int) -> bytes:
    """Fetch a pre-rendered terrain PNG from Lakebase."""
    with pool.connection() as conn:
        row = conn.execute(TERRAIN_TILE_QUERY, (z, x, y)).fetchone()
    return bytes(row[0]) if row and row[0] else b""


@app.get("/api/terrain/{z}/{x}/{y}.png")
async def get_terrain_tile(z: int, x: int, y: int):
    """Raster terrain tile endpoint — colored elevation PNG."""
    if pool is None:
        return Response(content=b"", media_type="image/png", status_code=204)

    try:
        tile_data = _query_terrain_tile(z, x, y)
    except Exception as e:
        print(f"Terrain tile error z={z} x={x} y={y}: {e}")
        return Response(content=b"", media_type="image/png", status_code=500)

    if not tile_data:
        return Response(content=b"", media_type="image/png", status_code=204)

    return Response(
        content=tile_data,
        media_type="image/png",
        headers={
            "Cache-Control": "public, max-age=3600",
            "Access-Control-Allow-Origin": "*",
        },
    )


@app.get("/api/terrain/debug/{z}/{x}/{y}")
async def debug_terrain_tile(z: int, x: int, y: int):
    """Debug endpoint for terrain tiles."""
    if pool is None:
        return {"error": "no pool"}
    try:
        with pool.connection() as conn:
            row = conn.execute("SELECT count(*) FROM terrain_tiles").fetchone()
            tile_count = row[0] if row else 0
            row = conn.execute(TERRAIN_TILE_QUERY, (z, x, y)).fetchone()
            has_tile = row is not None and row[0] is not None
            tile_size = len(row[0]) if has_tile else 0
            return {"tile_count": tile_count, "has_tile": has_tile, "tile_size": tile_size}
    except Exception as e:
        return {"error": str(e)}


ELEVATION_TABLE = os.environ.get("ELEVATION_TABLE", "")

ELEVATION_STATS_QUERY = """
    WITH parcel AS (
        SELECT geom_27700
        FROM {parcels_table}
        WHERE inspire_id = %s
    ),
    contained AS (
        SELECT e.elevation, e.rem, e.slope_deg, e.aspect_deg
        FROM parcel p
        JOIN {elevation_table} e
            ON e.geom && p.geom_27700
            AND ST_Contains(p.geom_27700, e.geom)
    ),
    nearest AS (
        SELECT e.elevation, e.rem, e.slope_deg, e.aspect_deg,
               ST_Distance(e.geom, ST_Centroid(p.geom_27700)) AS dist
        FROM parcel p, {elevation_table} e
        WHERE (SELECT count(*) FROM contained) = 0
          AND e.geom && ST_Expand(ST_Centroid(p.geom_27700), 100)
        ORDER BY e.geom <-> ST_Centroid(p.geom_27700)
        LIMIT 4
    ),
    idw AS (
        SELECT
            CASE WHEN min(dist) = 0 THEN 0
                 ELSE 1.0 / dist
            END AS w,
            elevation, rem, slope_deg, aspect_deg
        FROM nearest
        GROUP BY dist, elevation, rem, slope_deg, aspect_deg
    ),
    interpolated AS (
        SELECT
            1 AS point_count,
            ROUND((SUM(w * elevation) / SUM(w))::numeric, 1) AS elevation,
            ROUND((SUM(w * elevation) / SUM(w))::numeric, 1) AS max_elevation,
            ROUND((SUM(w * elevation) / SUM(w))::numeric, 1) AS min_elevation,
            ROUND((SUM(w * rem) / SUM(w))::numeric, 1) AS mean_rem,
            ROUND((SUM(w * rem) / SUM(w))::numeric, 1) AS min_rem,
            ROUND((SUM(w * slope_deg) / SUM(w))::numeric, 1) AS mean_slope,
            ROUND((SUM(w * slope_deg) / SUM(w))::numeric, 1) AS min_slope,
            ROUND((SUM(w * slope_deg) / SUM(w))::numeric, 1) AS max_slope,
            ROUND((DEGREES(ATAN2(
                SUM(w * SIN(RADIANS(aspect_deg))) / SUM(w),
                SUM(w * COS(RADIANS(aspect_deg))) / SUM(w)
            )) + 360)::numeric %% 360, 1) AS mean_aspect
        FROM idw
    ),
    from_contained AS (
        SELECT
            COUNT(*) AS point_count,
            ROUND(MIN(elevation)::numeric, 1) AS min_elevation,
            ROUND(MAX(elevation)::numeric, 1) AS max_elevation,
            ROUND(AVG(elevation)::numeric, 1) AS elevation,
            ROUND(AVG(rem)::numeric, 1) AS mean_rem,
            ROUND(MIN(rem)::numeric, 1) AS min_rem,
            ROUND(AVG(slope_deg)::numeric, 1) AS mean_slope,
            ROUND(MIN(slope_deg)::numeric, 1) AS min_slope,
            ROUND(MAX(slope_deg)::numeric, 1) AS max_slope,
            ROUND((DEGREES(ATAN2(
                AVG(SIN(RADIANS(aspect_deg))),
                AVG(COS(RADIANS(aspect_deg)))
            )) + 360)::numeric %% 360, 1) AS mean_aspect
        FROM contained
    )
    SELECT point_count, min_elevation, max_elevation, elevation,
           mean_rem, min_rem, mean_slope, min_slope, max_slope, mean_aspect
    FROM from_contained WHERE point_count > 0
    UNION ALL
    SELECT point_count, min_elevation, max_elevation, elevation,
           mean_rem, min_rem, mean_slope, min_slope, max_slope, mean_aspect
    FROM interpolated WHERE (SELECT count(*) FROM contained) = 0
"""


@app.get("/api/parcel/{inspire_id}/elevation")
async def get_parcel_elevation(inspire_id: str):
    """Compute elevation stats for a parcel by intersecting with elevation grid."""
    if pool is None:
        return {"error": "no database connection"}
    if not ELEVATION_TABLE:
        return {"error": "no elevation table configured"}

    try:
        query = ELEVATION_STATS_QUERY.format(
            elevation_table=ELEVATION_TABLE,
            parcels_table=LAKEBASE_TABLE,
        )
        with pool.connection() as conn:
            row = conn.execute(query, (inspire_id,)).fetchone()

        if not row or row[0] == 0:
            return {"inspire_id": inspire_id, "error": "no elevation data"}

        return {
            "inspire_id": inspire_id,
            "point_count": row[0],
            "elevation": {
                "min": float(row[1]),
                "max": float(row[2]),
                "mean": float(row[3]),
            },
            "rem": {
                "mean": float(row[4]),
                "min": float(row[5]),
            },
            "slope_deg": {
                "mean": float(row[6]),
                "min": float(row[7]),
                "max": float(row[8]),
            },
            "aspect_deg": float(row[9]),
        }
    except Exception as e:
        print(f"Elevation stats error for {inspire_id}: {e}")
        return {"inspire_id": inspire_id, "error": str(e)}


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
