# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

A Databricks Asset Bundle (DAB) that visualizes UK spatial data (INSPIRE land parcels + OS Terrain 50 rasters) through a Databricks App backed by Lakebase (PostGIS).

## Architecture

```
Databricks Lakehouse (Unity Catalog: stuart.spatial)
  -> Synced Tables -> Lakebase (PostGIS, Autoscaling)
                        |
                   FastAPI Backend (psycopg + st_asmvt)
                        |
                   MapLibre Frontend
                        |
                   Databricks App (serves both frontend + /api/ path)
```

- **Data ingestion**: Vector data (INSPIRE polygons) loaded via Spark JDBC to Lakebase, then converted to PostGIS geometry with spatial indexes. Raster data (OS Terrain 50) processed into pre-rendered Terrain-RGB tiles stored in Lakebase. Elevation analysis (slope, aspect, REM) computed via Spark and synced to Lakebase via JDBC.
- **Tile rendering**: PostGIS `st_asmvt` generates vector tiles on-the-fly, served by FastAPI. Terrain tiles are pre-rendered PNGs served via simple primary key lookup.
- **Frontend**: MapLibre GL JS renders vector tiles and hillshade from `raster-dem` source. Click popup shows per-parcel elevation stats queried on demand from Lakebase.
- **Infrastructure**: All Databricks resource configuration via Databricks SDK for Python (notebooks/pipelines) or CLI (local deploy/test).

## Key Constraints

- Unity Catalog: catalog `stuart`, schema `spatial` (or use workspace-linked catalog if one exists)
- Raw data stored in Databricks Volumes
- Cluster: classic all-purpose, DBR 18.1 Beta (need local filesystem + package installs)
- Lakebase: Autoscaling mode, not Provisioned
- Synced tables don't support GEOMETRY/GEOGRAPHY types — need a post-sync step in Lakebase to create geometry columns and spatial indexes
- Workspace provisioned via FEVM plugin

## Data Sources

- **Vector**: [INSPIRE polygons](https://use-land-property-data.service.gov.uk/datasets/inspire) — UK land parcel boundaries
- **Raster**: OS Terrain 50 (ASCII grid, 50m resolution) via `osdatahub` Python package
- **Elevation analysis**: Derived from OS Terrain 50 — elevation points, slope, aspect, and Relative Elevation Model (REM) as flood risk proxy

## Development Practice

- **Always check SDK method signatures before writing API calls.** Use `inspect.signature()` or `help()` locally to verify parameter names, types, and whether the method takes keyword args or typed objects. Don't guess — the cost of a failed job run is much higher than the cost of a quick local check.

## Key Dependencies

- Python: `fastapi`, `psycopg`, `databricks-sdk`, `osdatahub`
- Frontend: MapLibre GL JS
- PostGIS extensions in Lakebase

## Deployment

- **`deploy.sh`** runs the full pipeline: frontend build (Vite) → `databricks bundle deploy` → `databricks apps deploy`. Always use this rather than deploying steps individually.
- **`bundle deploy` respects `.gitignore`** — any files in `.gitignore` will be excluded from the workspace upload. This is why `src/app/static/` (the built frontend) must be tracked in git despite being a build artifact.
- **DAB `artifacts` only supports `whl` and `jar` types** — there is no built-in pre-deploy hook for arbitrary builds (like frontend assets). Use a wrapper script instead.
- **`bundle deploy` uploads files but does not redeploy the app** — you must explicitly call `databricks apps deploy` afterwards to restart the app with the new code.
- The app is not defined as a DAB resource (only jobs are in `resources/jobs.yml`), so it's deployed via CLI separately.

## Tile Serving & Performance

- **Request coalescing**: The tile endpoint uses a coalescing cache — concurrent requests for the same tile share a single DB query rather than each hitting Lakebase independently. This is critical because MapLibre re-requests tiles frequently around the `minzoom` boundary.
- **MapLibre overzooming**: Setting `maxzoom` equal to `minzoom` on a vector source makes MapLibre fetch tiles at only one zoom level and geometrically scale them for higher zooms. Useful when geometry detail doesn't increase at higher zooms, but prevents simplification from refining at higher zooms.
- **Cartographic generalisation**: PostGIS `ST_SimplifyVW` (Visvalingam-Whyatt) is used to reduce vertex count in the MVT query. The tolerance is area-based (square degrees for EPSG:4326 data), so it needs a scaling factor to be effective. `ST_Simplify` (Douglas-Peucker) is distance-based and simpler to tune but produces less visually pleasing results.
- **Coordinate system matters for simplification**: The geometry in `parcels_geo` is stored in EPSG:4326 (degrees), transformed from EPSG:27700 (BNG/meters) during the sync step. Simplification tolerances must be in the same units as the geometry — degrees for 4326, meaning raw tolerance values are very small numbers.
- **MapLibre `idle` event** is the reliable way to detect when all tiles have loaded. Counting individual `sourcedataloading`/`sourcedata` events is unreliable — they don't fire symmetrically, especially with overzoomed tiles.

## Terrain-RGB Tile Pipeline

- **Pipeline**: ASC files → `gdalbuildvrt` → `gdalwarp` (EPSG:27700→3857, bilinear, tiled GeoTIFF) → `rasterio` windowed reads per tile → Terrain-RGB encoding → PNG → Lakebase `terrain_tiles` table
- **Terrain-RGB encoding**: `elevation = -10000 + (R*65536 + G*256 + B) * 0.1` (Mapbox convention). Invertible — MapLibre decodes natively for hillshade and 3D terrain.
- **Resampling matters**: Use `bilinear` (not `nearest`) when rendering tiles from 50m source data, otherwise high-zoom tiles show blocky "minecraft" staircase artifacts. At z=14 each pixel is ~9.6m, oversampling the 50m grid by 5x.
- **Zoom levels**: z=8–14. Lower zooms (8–9) add negligible tile count (~20 tiles for all of GB) but avoid the alternative of serving z=10 tiles at z=8, which would require ~1200 tile requests per viewport.
- **3D terrain (`map.setTerrain`)**: Disabled — causes camera snap-back at high zoom. Hillshade layer used instead.
- **gdalwarp flags**: Always use `-overwrite`, `-dstnodata -9999`, `-r bilinear`, `-co TILED=YES`. Without `-dstnodata`, nodata converts to 0 and appears as sea-level elevation.

## Elevation Analysis Pipeline

- **Custom PySpark DataSource**: `AscGridDataSource` reads ESRI ASCII Grid files in parallel — one partition per `.asc` file. Must return `InputPartition` subclass instances (not plain dicts) from `partitions()`.
- **Slope/aspect**: Computed via four equi-joins on exact ±50m grid coordinates (the OS Terrain 50 grid is perfectly regular). No spatial indexing needed — just exact key matches on `easting`/`northing`.
- **Relative Elevation Model (REM)**: `elevation - min(elevation within 500m)`. Implemented as a spatial self-join using grid-based bucketing (bucket size = search radius). Points near local minima (rivers, valley floors) have REM ≈ 0 = high flood risk.
- **Lakebase sync**: Spark JDBC write (distributed from workers) + PostGIS post-step to add `geometry(Point, 27700)` column and GIST spatial index. The `postgres.create_synced_table` SDK method exists in docs but is not yet released (as of SDK 0.102.0).

## Spatial Query Performance

- **Parcel elevation query**: Uses a CTE to transform the parcel geometry to EPSG:27700 once, then `e.geom && p.geom_27700` hits the GIST index for fast bbox filtering before expensive `ST_Contains`. Without this pattern, `ST_Transform` in the join condition prevents index use and causes timeouts.
- **IDW interpolation fallback**: Small parcels that contain no 50m grid points fall back to inverse distance weighting from the 4 nearest points within 100m (`ST_Expand` + `<->` operator). The `ST_Expand` bbox is essential — without it, the `<->` nearest-neighbor search does a full table scan on 114M rows.
- **Avoid full table scans**: Never use `COUNT(*)` or `GROUP BY` on the elevation table (~114M rows) without a spatial/bbox filter. Even `SELECT count(*) FROM elevation_analysis WHERE geom IS NOT NULL` will time out.

## OS Terrain 50 Data Quirks

- **Grid square extraction**: The download ZIP contains nested ZIPs per grid square. Some grid squares (TQ, TL, etc.) require recursive extraction. Use grid square prefix matching, not file count thresholds.
- **No NODATA header**: Some ASC files omit `NODATA_value` — default to `-9999`. Values ≤ 0 near coastlines may be valid (below sea level) or nodata, depending on context.
- **ARM architecture**: GDAL and rasterio may crash on Graviton (ARM) instances with SIGABRT. Use x86 instance types for raster processing.
- **VRT over merge**: `gdal_merge.py` hits argument list length limits with 2858+ files. Use `gdalbuildvrt` instead — rasterio reads VRT files natively.
- **PyPI proxy**: The Databricks workspace PyPI proxy is only required on local machines, not in notebook `%pip install` commands.

## Reference Implementations

- Daniel's st_asmvt viewport app: `github.com/daniel-sparing_data/lakebase-viewport-app`
- Raster forward ETL patterns: `github.com/sllynn/raster-forwardETL`
- INSPIRE download example: `github.com/sllynn/INSPIRE-DEM-join-benchmark`
