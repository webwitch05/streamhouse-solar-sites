# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Bronze: raw ingest with Auto Loader
# MAGIC
# MAGIC Loads the JSON files from the landing Volume into the Delta table `bronze_readings`.
# MAGIC Nothing is cleaned here: duplicates, late readings and bad values all stay.
# MAGIC Bronze only adds two tracking columns: `source_file` and `ingested_at`.
# MAGIC
# MAGIC | idea | what it does |
# MAGIC |---|---|
# MAGIC | **Auto Loader** (`cloudFiles`) | finds files in a folder that have not been loaded yet |
# MAGIC | **checkpoint** | remembers which files were loaded, so each file is loaded exactly once |
# MAGIC | **schema location** | where the inferred schema is saved, so every run uses the same columns |
# MAGIC | **`availableNow` trigger** | load everything new, then stop (the only trigger serverless allows) |

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "streamhouse")
dbutils.widgets.dropdown("reset_bronze", "false", ["false", "true"])

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
RESET_BRONZE = dbutils.widgets.get("reset_bronze") == "true"

LANDING_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/landing/readings"
CHECKPOINT = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints/bronze_readings"
SCHEMA_LOCATION = CHECKPOINT  # Auto Loader keeps its saved schema in a _schemas folder in here
BRONZE = f"{CATALOG}.{SCHEMA}.bronze_readings"

print("reading from :", LANDING_DIR)
print("writing to   :", BRONZE)
print("checkpoint   :", CHECKPOINT)

# COMMAND ----------

# A Volume to hold checkpoints. Checkpoints are pipeline state, not data, so they get their own place.
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.checkpoints")

if RESET_BRONZE:
    # Table and checkpoint must be reset TOGETHER. Deleting only the checkpoint would load every
    # file again into the old table (duplicates); deleting only the table would make the
    # checkpoint skip files that are no longer in it.
    spark.sql(f"DROP TABLE IF EXISTS {BRONZE}")
    dbutils.fs.rm(CHECKPOINT, recurse=True)
    print("bronze table and checkpoint reset.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your part, 1 of 3: read the landing folder with Auto Loader
# MAGIC
# MAGIC Build `raw` by chaining onto `spark.readStream`, one method per line:
# MAGIC
# MAGIC | # | method | what to pass |
# MAGIC |---|---|---|
# MAGIC | 1 | `.format(...)` | the Auto Loader source name: `"cloudFiles"` |
# MAGIC | 2 | `.option(key, value)` | key `"cloudFiles.format"`: the file type in the folder |
# MAGIC | 3 | `.option(key, value)` | key `"cloudFiles.schemaLocation"`: the variable `SCHEMA_LOCATION` |
# MAGIC | 4 | `.option(key, value)` | key `"cloudFiles.inferColumnTypes"`, value `"true"` (else all text) |
# MAGIC | 5 | `.load(...)` | the folder to read: which variable? |
# MAGIC
# MAGIC Option values are always **strings**, so write `"true"`, not `True`.

# COMMAND ----------

from pyspark.sql import functions as F

raw = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", SCHEMA_LOCATION)
    .option("cloudFiles.inferColumnTypes", "true")
    .load(LANDING_DIR)
)

if not getattr(raw, "isStreaming", False):
    raise NotImplementedError("Finish TODO 1-5: `raw` should be a streaming DataFrame (did you call .load?).")
raw.printSchema()  # the columns Auto Loader inferred

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your part, 2 of 3: add the two tracking columns
# MAGIC
# MAGIC Chain two `.withColumn(name, value)` calls onto `raw`:
# MAGIC
# MAGIC | # | column name | value |
# MAGIC |---|---|---|
# MAGIC | 6 | `"source_file"` | the path of the file each row came from: `F.col("_metadata.file_path")` |
# MAGIC | 7 | `"ingested_at"` | the time bronze loaded the row: which `F.` function gives "now"? |
# MAGIC
# MAGIC `_metadata` is a hidden column Spark adds to every file it reads (you used
# MAGIC `_metadata.file_modification_time` in notebook 01).

# COMMAND ----------

bronze_df = (
    raw
    .withColumn("source_file", F.col("_metadata.file_path"))
    .withColumn("ingested_at", F.current_timestamp())
)

missing = {"source_file", "ingested_at"} - set(bronze_df.columns)
if missing:
    raise NotImplementedError(f"Finish TODO 6-7: missing column(s) {sorted(missing)}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your part, 3 of 3: write to the bronze table
# MAGIC
# MAGIC Chain onto `bronze_df.writeStream`:
# MAGIC
# MAGIC | # | method | what to pass |
# MAGIC |---|---|---|
# MAGIC | 8 | `.option(key, value)` | key `"checkpointLocation"`: which variable? |
# MAGIC | 9 | `.trigger(...)` | `availableNow=True` (load everything new, then stop) |
# MAGIC | 10 | `.toTable(...)` | the table name: which variable? |
# MAGIC
# MAGIC `.toTable(...)` starts the stream and returns a *query* object. The line after it waits
# MAGIC until the query has finished loading everything new.

# COMMAND ----------

rows_before = spark.table(BRONZE).count() if spark.catalog.tableExists(BRONZE) else 0

query = (
    bronze_df.writeStream
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(BRONZE)
)

if not hasattr(query, "awaitTermination"):
    raise NotImplementedError("Finish TODO 8-10: end the chain with .toTable(...) to start the stream.")
query.awaitTermination()

rows_after = spark.table(BRONZE).count()
print(f"rows loaded this run: {rows_after - rows_before}   (bronze total: {rows_after})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks
# MAGIC Bronze should hold every row from every landing file, faults included.

# COMMAND ----------

bronze = spark.table(BRONZE)

landing_files = [f for f in dbutils.fs.ls(LANDING_DIR) if f.name.endswith(".json")]
loaded_files = bronze.select("source_file").distinct().count()
print(f"files in landing : {len(landing_files)}")
print(f"files in bronze  : {loaded_files}")
print(f"rows in bronze   : {bronze.count()}")

# The faults from the simulator must still be here: bronze does not clean.
dupes = bronze.groupBy("device_id", "event_time").count().filter("count > 1").count()
bad = bronze.filter(
    (F.col("power_kw") < 0) | ~F.col("voltage_v").between(180, 280) | ~F.col("temp_c").between(-40, 90)
).count()
rescued = bronze.filter(F.col("_rescued_data").isNotNull()).count()
print(f"duplicate keys   : {dupes}   (expected > 0)")
print(f"out-of-range rows: {bad}   (expected > 0)")
print(f"rescued rows     : {rescued}   (expected 0: every value fitted the schema)")

display(bronze.orderBy(F.desc("ingested_at")).limit(20))
