# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Silver: clean, dedupe, validate, enrich
# MAGIC
# MAGIC Streams from `bronze_readings` and splits every reading two ways:
# MAGIC - **valid** rows -> `silver_readings` (enriched with the current site from `dim_site`)
# MAGIC - **invalid** rows -> `quarantine_readings` (kept, not deleted, so failures can be studied)
# MAGIC
# MAGIC | idea | what it does |
# MAGIC |---|---|
# MAGIC | **type the fields** | `event_time` arrives as text; make it a real timestamp |
# MAGIC | **watermark** | how late a reading may be; older ones are dropped and old state is forgotten |
# MAGIC | **dedupe** | the same `(device_id, event_time)` twice is kept once |
# MAGIC | **quality rule** | non-null ids and every value inside `VALID_RANGES` |
# MAGIC | **enrich** | join the current site row: `site_sk`, `capacity_kw`, `location` |

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "streamhouse")
dbutils.widgets.text("watermark_minutes", "30")
dbutils.widgets.dropdown("reset_silver", "false", ["false", "true"])

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
WATERMARK = f"{int(dbutils.widgets.get('watermark_minutes'))} minutes"
RESET_SILVER = dbutils.widgets.get("reset_silver") == "true"

BRONZE = f"{CATALOG}.{SCHEMA}.bronze_readings"
DIM = f"{CATALOG}.{SCHEMA}.dim_site"
SILVER = f"{CATALOG}.{SCHEMA}.silver_readings"
QUARANTINE = f"{CATALOG}.{SCHEMA}.quarantine_readings"

# One checkpoint per output table: each stream remembers its own progress.
CHECKPOINTS = f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints"
SILVER_CHECKPOINT = f"{CHECKPOINTS}/silver_readings"
QUARANTINE_CHECKPOINT = f"{CHECKPOINTS}/quarantine_readings"

print("reading from :", BRONZE)
print("writing to   :", SILVER, "and", QUARANTINE)
print("watermark    :", WATERMARK)

# COMMAND ----------

# Make `src/` importable, so the quality rule uses the same VALID_RANGES as the simulator.
import os
import sys

src_path = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if src_path not in sys.path:
    sys.path.insert(0, src_path)

from pyspark.sql import functions as F  # noqa: E402

from streamhouse.simulator import VALID_RANGES  # noqa: E402

print(VALID_RANGES)

# COMMAND ----------

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.checkpoints")

if RESET_SILVER:
    # Same rule as bronze: drop each table together with its checkpoint.
    for table, checkpoint in [(SILVER, SILVER_CHECKPOINT), (QUARANTINE, QUARANTINE_CHECKPOINT)]:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        dbutils.fs.rm(checkpoint, recurse=True)
    print("silver, quarantine and their checkpoints reset.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your part, 1 of 3: type, watermark, dedupe
# MAGIC
# MAGIC Chain onto `spark.readStream.table(BRONZE)`, one method per line:
# MAGIC
# MAGIC | # | method | what to pass |
# MAGIC |---|---|---|
# MAGIC | 1 | `.withColumn(name, value)` | name `"event_time"`, value `F.col(...).cast("timestamp")` |
# MAGIC | 2 | `.withWatermark(column, delay)` | the event-time column, and the variable `WATERMARK` |
# MAGIC | 3 | `.dropDuplicates([...])` | a **list** of the two key columns that define "the same reading" |
# MAGIC
# MAGIC Order matters: the watermark must come **before** `dropDuplicates`, so Spark knows when it may
# MAGIC forget old keys. Without a watermark the dedupe memory would grow forever.

# COMMAND ----------

deduped = (
    spark.readStream.table(BRONZE)
    .withColumn("event_time", F.col("event_time").cast("timestamp"))
    .withWatermark("event_time", WATERMARK)
    .dropDuplicates(["device_id", "event_time"])
)

if dict(deduped.dtypes).get("event_time") != "timestamp":
    raise NotImplementedError("Finish TODO 1: event_time should be cast to a timestamp.")
deduped.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your part, 2 of 3: the quality rule
# MAGIC
# MAGIC Write one condition that is **true for a good reading**. Join the checks with `&` (and):
# MAGIC
# MAGIC | # | check | how |
# MAGIC |---|---|---|
# MAGIC | 4 | ids are present | `F.col("device_id").isNotNull()`, same for `site_id` |
# MAGIC | 5 | values in range | `in_range("power_kw")`, and the same for `voltage_v`, `temp_c`, `irradiance` |
# MAGIC
# MAGIC `in_range` is a small helper below: it looks the limits up in `VALID_RANGES`.

# COMMAND ----------


def in_range(column):
    """True when the column is between its VALID_RANGES limits (inclusive)."""
    low, high = VALID_RANGES[column]
    return F.col(column).between(low, high)


rule = (
    in_range("irradiance")  # one done for you as an example
    & in_range("power_kw")
    & in_range("temp_c")
    & in_range("voltage_v")
    & F.col("device_id").isNotNull()
    & F.col("site_id").isNotNull()
)

# A missing value makes a comparison NULL (unknown), not False. A NULL row would then match
# neither filter below and vanish. coalesce turns NULL into False, so it is quarantined instead.
is_valid = F.coalesce(rule, F.lit(False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your part, 3 of 3: enrich with the current site
# MAGIC
# MAGIC `current_sites` is a normal (not streaming) table read: one row per site.
# MAGIC Join it onto the valid readings:
# MAGIC
# MAGIC | # | method | what to pass |
# MAGIC |---|---|---|
# MAGIC | 6 | `.join(other, on, how)` | the sites DataFrame, the shared column name, and `"left"` |
# MAGIC
# MAGIC Why `"left"`: a reading whose site is missing from `dim_site` is kept (with empty site columns),
# MAGIC not silently dropped. The checks cell counts those.

# COMMAND ----------

current_sites = (
    spark.table(DIM)
    .filter("is_current = true")
    .select("site_id", "site_sk", "capacity_kw", "location")
)

valid = (
    deduped.filter(is_valid)
    .join(current_sites, on="site_id", how="left")
)
invalid = deduped.filter(~is_valid).withColumn("quarantined_at", F.current_timestamp())

if "site_sk" not in valid.columns:
    raise NotImplementedError("Finish TODO 6: join current_sites so valid rows get site_sk.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write both outputs
# MAGIC Two streams, each with its own checkpoint, same pattern as bronze. Each reads the new bronze rows,
# MAGIC applies the same steps, and keeps only its half.

# COMMAND ----------

OUTPUTS = [(valid, SILVER, SILVER_CHECKPOINT), (invalid, QUARANTINE, QUARANTINE_CHECKPOINT)]

counts_before = {}
for _, table, _ in OUTPUTS:
    counts_before[table] = spark.table(table).count() if spark.catalog.tableExists(table) else 0

for df, table, checkpoint in OUTPUTS:
    query = (
        df.writeStream
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()

for table in (SILVER, QUARANTINE):
    after = spark.table(table).count()
    print(f"{table.split('.')[-1]:<20} loaded this run: {after - counts_before[table]:>5}   total: {after}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks

# COMMAND ----------

bronze = spark.table(BRONZE)
silver = spark.table(SILVER)
quarantine = spark.table(QUARANTINE)

n_bronze, n_silver, n_quarantine = bronze.count(), silver.count(), quarantine.count()
bronze_keys = bronze.select("device_id", "event_time").distinct().count()
print(f"bronze rows            : {n_bronze}")
print(f"bronze distinct keys   : {bronze_keys}   (bronze rows minus duplicates)")
print(f"silver + quarantine    : {n_silver + n_quarantine}")
print(f"removed                : {n_bronze - n_silver - n_quarantine}   (duplicates + too late)")
print(f"  of which duplicates  : {n_bronze - bronze_keys}")
print(f"  of which too late    : {bronze_keys - n_silver - n_quarantine}   (dropped by the watermark)")

silver_dupes = silver.groupBy("device_id", "event_time").count().filter("count > 1").count()
silver_bad = silver.filter(~is_valid).count()
silver_no_site = silver.filter(F.col("site_sk").isNull()).count()
print(f"silver duplicate keys  : {silver_dupes}   (expected 0)")
print(f"silver invalid rows    : {silver_bad}   (expected 0)")
print(f"silver rows with no site: {silver_no_site}   (expected 0)")

display(quarantine.orderBy(F.desc("quarantined_at")).limit(20))
