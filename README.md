# UK Land Parcels & Terrain Explorer

An interactive map application that overlays **UK land parcel boundaries** with **terrain elevation data**, letting you click any parcel to see its elevation profile, slope, aspect, and flood-risk proxy. Built on Databricks with Lakebase (PostGIS) as the spatial serving layer.

## What does the map show?

The application renders two spatial layers over an OpenStreetMap basemap:

- **Terrain hillshade** -- derived from Ordnance Survey Terrain 50 elevation data (50m grid resolution), rendered as a shaded relief layer that makes the landscape's topography visible at a glance.
- **INSPIRE land parcel boundaries** -- the official registered land ownership polygons for England and Wales, shown as blue outlines when you zoom in past z13.

Click any parcel to see a popup with per-parcel statistics computed from the underlying elevation grid:

| Metric | Description |
|--------|-------------|
| **Elevation** | Min, max, and mean height above sea level (metres) |
| **Slope** | Steepness in degrees, derived from neighbouring grid points |
| **Aspect** | Compass direction the slope faces |
| **REM** | Relative Elevation Model -- how far above the local minimum (rivers/valley floors). Low REM = higher flood risk |

## Data sources

| Dataset | Source | Resolution | Format |
|---------|--------|------------|--------|
| Land parcel boundaries | [INSPIRE Index Polygons](https://use-land-property-data.service.gov.uk/datasets/inspire) (HM Land Registry) | Cadastral | GML polygons |
| Elevation | [OS Terrain 50](https://www.ordnancesurvey.co.uk/products/os-terrain-50) via `osdatahub` Python package | 50m grid | ESRI ASCII Grid |

## Architecture

```
                   +-----------------------+
                   |   Databricks Jobs     |
                   |  (data ingestion &    |
                   |   analysis notebooks) |
                   +-----------+-----------+
                               |
                   Spark JDBC / Synced Tables
                               |
                   +-----------v-----------+
                   |  Lakebase (PostGIS)   |
                   |  - parcels_geo        |
                   |  - elevation_analysis |
                   |  - terrain_tiles      |
                   +-----------+-----------+
                               |
                   +-----------v-----------+
                   |  FastAPI backend      |
                   |  - /api/tiles (MVT)   |
                   |  - /api/terrain (PNG) |
                   |  - /api/parcel/*/     |
                   |    elevation          |
                   +-----------+-----------+
                               |
                   +-----------v-----------+
                   |  MapLibre GL JS       |
                   |  (Vite-built SPA)     |
                   +-----------------------+
                   Served as a Databricks App
```

**Data pipeline** (Databricks notebooks, run as jobs):

1. **download_inspire.py** -- Downloads INSPIRE polygon GML files into a Unity Catalog Volume, loads them into a Delta table.
2. **download_os_terrain.py** -- Downloads OS Terrain 50 ASCII grids, builds a VRT mosaic, reprojects to Web Mercator, renders Terrain-RGB PNG tiles at zoom levels 8--14, and batch-inserts them into Lakebase.
3. **sync_to_lakebase.py** -- Creates a synced table to replicate parcel geometries from Delta into Lakebase, then runs a PostGIS post-sync step to convert EWKB binary back into proper geometry columns with GIST spatial indexes.
4. **elevation_analysis.py** -- Computes slope, aspect, and Relative Elevation Model from the raw elevation grid using PySpark spatial joins, then writes results to Lakebase via Spark JDBC.

**Serving layer** (Databricks App):

- **FastAPI** serves vector tiles on the fly using PostGIS `ST_AsMVT`, with Visvalingam-Whyatt simplification scaled by zoom level.
- Terrain tiles are pre-rendered PNGs looked up by `(z, x, y)` primary key.
- Per-parcel elevation stats are queried on demand with a spatially-indexed CTE pattern.
- Connection pooling with automatic OAuth token refresh via the Databricks SDK.

**Frontend**:

- MapLibre GL JS renders the vector tile and `raster-dem` hillshade layers.
- UI controls for layer visibility, hillshade opacity, and geometry simplification level.

## Repository structure

```
databricks.yml              # Databricks Asset Bundle config
deploy.sh                   # Full deploy script (build + bundle + app)
resources/
  jobs.yml                  # Job definitions for all data pipeline notebooks
src/
  notebooks/
    setup_lakebase.py       # One-time Lakebase project + database setup
    download_inspire.py     # INSPIRE polygon ingestion
    download_os_terrain.py  # OS Terrain 50 download + terrain tile rendering
    sync_to_lakebase.py     # Delta -> Lakebase synced table + PostGIS indexes
    elevation_analysis.py   # Slope, aspect, REM computation + Lakebase load
  app/
    app.py                  # FastAPI tile server
    app.yaml                # Databricks App config
    requirements.txt        # Python dependencies for the app
    static/                 # Built frontend assets (checked in for deployment)
  frontend/
    src/main.js             # MapLibre map application
    vite.config.js          # Vite build config
```

## Prerequisites

- A Databricks workspace with **Lakebase** (Autoscaling mode) enabled
- Databricks CLI installed and configured with a profile
- Node.js (for building the frontend)
- Python 3.10+

## Getting started

### 1. Configure the bundle

Edit `databricks.yml` to point at your workspace and set your preferred catalog/schema:

```yaml
workspace:
  host: https://your-workspace.cloud.databricks.com

variables:
  catalog:
    default: "your_catalog"
  schema:
    default: "spatial"
  lakebase_project_id:
    default: "landparcels"
```

### 2. Set up Lakebase

Run the `setup_lakebase.py` notebook (or as a one-off job) to create the Lakebase project, database, and enable PostGIS.

### 3. Run the data pipeline

Deploy and run the jobs in order:

```bash
databricks bundle deploy
databricks bundle run download-inspire
databricks bundle run download-os-terrain
databricks bundle run sync-to-lakebase
databricks bundle run elevation-analysis
```

### 4. Deploy the app

The `deploy.sh` script handles the full deployment -- building the frontend, deploying the bundle, configuring the Lakebase resource binding, and restarting the app:

```bash
./deploy.sh
```

### 5. Open the app

Once deployed, open the app URL shown in your Databricks workspace under **Apps**. Zoom in past z13 to see parcel boundaries, and click any parcel to query its elevation profile.
