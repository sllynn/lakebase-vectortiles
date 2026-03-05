## Problem/Opportunity Statement
Many customers want to visualise spatial data that they have processed in Databricks.

At the moment, the options for doing this within e.g. AI/BI dashboards are extremely limited (they only support point maps and choropleths).

We talk about patterns where data could be visualised in custom applications, either hosted within Databricks or in GIS platforms such as ArcGIS or QGIS. Connectors exist for some but not all of these options (and, in general, they don't scale easily).

Proven, universal protocols for sharing spatial data exist: e.g. those published by the OGC (WMS, WMTS) and XYZ tiles.

We don't have an opinionated pattern for satisfying this kind of use case that has been validated against a large dataset.

What we _do_ have is a couple of new and interesting options for serving up spatial data. For example: with the introduction of [Lakebase](https://docs.databricks.com/aws/en/oltp/), we could potentially replicate data from the Lakehouse into a Postgres database with the PostGIS extensions already installed. This would allow us to:
+ render vector tiles using the `st_asmvt` function and serve them up directly from inside the app using the same pattern that my colleague Daniel has demonstrated [here](https://github.com/daniel-sparing_data/lakebase-viewport-app/tree/main);
+ Serve rasters out of PostGIS via WMS, e.g. this [blog post](https://muetsch.io/serving-raster-data-from-postgis-as-wms-using-python-and-fastapi-or-flask.html).

## Proposed Solution
A Databricks Asset Bundle that can be deployed to visualise e.g. one of our sample datasets in a Databricks App and a well-known raster dataset.

## What does the final deliverable / impact for this project look like?

Asset bundle that packages a demo with:
+ A mapping front end accessible through Databricks Apps;
+ A backend, served through the same App that talks to Lakebase;
+ Pipelines for loading vector and raster data into Lakebase tables; and
+ Scripts that use the Databricks SDK for Python and psycopg to: deploy lakebase, create a database, provide access to the database for the app, enable the postgis extension etc.

Data sources:
+ Vector data: download and parse [INSPIRE polygons](https://use-land-property-data.service.gov.uk/datasets/inspire) for the entire UK (example notebook [here](https://github.com/sllynn/INSPIRE-DEM-join-benchmark/blob/main/download%20INSPIRE%20polygons.ipynb))
+ Raster data: download the OS Terrain 50 dataset in ASCII grid format using the `osdatahub` python package ([docs](https://osdatahub.readthedocs.io/)) (example notebook [here](https://github.com/sllynn/raster-forwardETL/blob/main/ogr2ogr.ipynb))

Backend for tile rendering:
+ Lakebase (PostGIS st_asmvt) accessed via psycopg python package

Serving layer:
+ [FastAPI](https://apps-cookbook.dev/docs/fastapi/getting_started/create/)

Tiles will be served out to the co-located mapping front end, while the backend can also be accessed externally at the `/api/` URL path. We'll use that in a face-to-face demo but might also want to include instructions as to how to connect QGIS to this API, set-up authentication via OAuth 2.0 U2M etc.

Front end map renderers to be considered:
- MapLibre (preferred)
- deck.gl

An extension challenge:
+ Think about how we could introduce a simply query parameter to the mapping front end.
+ Possible ideas:
	+ Filter the INSPIRE polygons for just footprints that existed in the database prior to some cut-off date.
	+ (hard, would require pre-computation but would make a great demo) create a processing job in the lakehouse that combines the two datasets to compute the minimum and maximum heights of each INSPIRE polygons, push this into the lakebase table and exposure this as a filter in the front-end.

Useful resources:
+ [Connecting databricks apps to lakebase autoscaling](https://docs.databricks.com/aws/en/oltp/projects/tutorial-databricks-apps-autoscaling)
+ [Daniel's example of using st_asmvt for dynamic tile generation and serving](https://github.com/daniel-sparing_data/lakebase-viewport-app/tree/main)
+ [Repository that shows patterns for loading spatial data into lakebase](https://github.com/sllynn/raster-forwardETL/tree/main)
+ PostGIS [reference docs](https://postgis.net/docs/manual-3.3/). Familiarise yourself with the parts around the PostGIS [data types](https://postgis.net/docs/manual-3.3/using_postgis_dbmanagement.html#PostGIS_Geometry), [CRS handling](https://postgis.net/docs/manual-3.3/using_postgis_dbmanagement.html#spatial_ref_sys), [spatial indexes](https://postgis.net/docs/manual-3.3/using_postgis_dbmanagement.html#build-indexes) etc.

## Notes on implementation
### Guidelines
+ All configuration of Databricks resources should be accomplished via the Databricks SDK for Python (in notebook / pipeline code) or the CLI (when working locally to deploy or test resources)

### Databricks resources
+ Use the FEVM plugin to create a fresh sandbox workspace to perform our development and test work.
+ Use an all-purpose classic Cluster with the latest version of the Databricks Runtime (18.1 Beta) for downloading datasets, running pipelines etc. We'll need to install packages and potentially interact with the local filesystem so avoid the serverless compute option.
+ Use Lakebase Autoscaling, not Provisioned.
+ When creating objects inside Unity Catalog, use the catalog name 'stuart' and schema name 'spatial' if possible. If there's already a catalog created that's linked to the workspace then use that instead.
+ Store raw data in Databricks Volumes.

### Ingestion patterns
+ I'm anticipating the vector data being 'mirrored-in' to Lakebase by creating [synced-tables](https://docs.databricks.com/aws/en/oltp/projects/sync-tables)
	+ Of course the lakehouse spatial datatypes (GEOMETRY and GEOGRAPHY) are not supported by this sync process, so we'll need a query we can execute in lakebase that will translate the incoming data into a PostGIS GEOMETRY column, update indexes etc. 
	+ Check out the advice [here](https://docs.google.com/document/d/1lwzR7cGLpLsK9pMh1qkIL1r2EB69Xh1P7bmM1c8dV4g/edit?tab=t.0) but bear in mind that it might be better to create a new table altogether that has a spatial index on the geometry column and copy the incoming data into this.
+ Reverse ETL via synced tables won't be possible for the raster data, so load that in using raster2pgsql as per the example provided.