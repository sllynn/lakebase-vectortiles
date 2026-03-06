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

- **Data ingestion**: Vector data (INSPIRE polygons) loaded via synced tables from Lakehouse to Lakebase, then converted to PostGIS geometry with spatial indexes. Raster data (OS Terrain 50) loaded via `raster2pgsql`.
- **Tile rendering**: PostGIS `st_asmvt` generates vector tiles on-the-fly, served by FastAPI.
- **Frontend**: MapLibre GL JS renders vector tiles. Also accessible externally at `/api/` for QGIS/other GIS clients.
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
- **Raster**: OS Terrain 50 (ASCII grid) via `osdatahub` Python package

## Development Practice

- **Always check SDK method signatures before writing API calls.** Use `inspect.signature()` or `help()` locally to verify parameter names, types, and whether the method takes keyword args or typed objects. Don't guess — the cost of a failed job run is much higher than the cost of a quick local check.

## Key Dependencies

- Python: `fastapi`, `psycopg`, `databricks-sdk`, `osdatahub`
- Frontend: MapLibre GL JS
- PostGIS extensions in Lakebase

## Reference Implementations

- Daniel's st_asmvt viewport app: `github.com/daniel-sparing_data/lakebase-viewport-app`
- Raster forward ETL patterns: `github.com/sllynn/raster-forwardETL`
- INSPIRE download example: `github.com/sllynn/INSPIRE-DEM-join-benchmark`
