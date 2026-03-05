# Databricks notebook source
# MAGIC %md
# MAGIC # Download INSPIRE Land Parcels
# MAGIC Downloads INSPIRE polygon GML files and loads into Unity Catalog.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = "raw_data"
TABLE = f"{CATALOG}.{SCHEMA}.inspire_parcels"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Download INSPIRE Data

# COMMAND ----------

# TODO: Download INSPIRE polygon GML files from
# https://use-land-property-data.service.gov.uk/datasets/inspire
# Store raw files in Databricks Volume

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parse and Load to Delta

# COMMAND ----------

# TODO: Parse GML files and write to Delta table
# spark.write.format("delta").saveAsTable(TABLE)
