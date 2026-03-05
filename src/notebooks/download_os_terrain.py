# Databricks notebook source
# MAGIC %md
# MAGIC # Download OS Terrain 50
# MAGIC Downloads OS Terrain 50 raster data via the osdatahub package.

# COMMAND ----------

# MAGIC %pip install osdatahub

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = "raw_data"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download Raster Data

# COMMAND ----------

# TODO: Use osdatahub to download OS Terrain 50 ASCII grid files
# from osdatahub import DataPackageDownload
# Store in Databricks Volume

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load to Lakebase via raster2pgsql

# COMMAND ----------

# TODO: Use raster2pgsql to load ASCII grid data into Lakebase
