# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Sensor simulator
# MAGIC
# MAGIC Writes one JSON-lines file every few seconds into the landing Volume. Each line is one
# MAGIC reading: `device_id, site_id, event_time, power_kw, voltage_v, temp_c, irradiance`.
# MAGIC
# MAGIC Faults injected on purpose (rates set by the widgets, ~5% each):
# MAGIC - **late** readings: `event_time` 10-60 minutes in the past
# MAGIC - **duplicates**: the same reading sent again in the next file
# MAGIC - **out-of-range** values: negative power, impossible voltage or temperature
# MAGIC
# MAGIC The logic lives in `src/streamhouse/simulator.py` (unit-tested). This notebook only
# MAGIC sets parameters and runs the loop. Run it from a Git folder so `../src` is importable.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "streamhouse")
dbutils.widgets.text("volume", "landing")
dbutils.widgets.text("num_batches", "60")  # 60 x 5 s = 5 minutes
dbutils.widgets.text("interval_seconds", "5")
dbutils.widgets.text("devices_per_site", "4")
dbutils.widgets.text("late_rate", "0.05")
dbutils.widgets.text("duplicate_rate", "0.05")
dbutils.widgets.text("out_of_range_rate", "0.05")
dbutils.widgets.text("late_min_minutes", "10.0")
dbutils.widgets.text("late_max_minutes", "60.0")
dbutils.widgets.text("seed", "")  # blank = different data each run
dbutils.widgets.dropdown("reset_landing", "false", ["false", "true"])

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
VOLUME = dbutils.widgets.get("volume")
NUM_BATCHES = int(dbutils.widgets.get("num_batches"))
INTERVAL_SECONDS = float(dbutils.widgets.get("interval_seconds"))
DEVICES_PER_SITE = int(dbutils.widgets.get("devices_per_site"))
SEED = int(dbutils.widgets.get("seed")) if dbutils.widgets.get("seed") else None
RESET_LANDING = dbutils.widgets.get("reset_landing") == "true"

LANDING_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/readings"
print(f"Landing folder: {LANDING_DIR}")

# COMMAND ----------

# Make `src/` importable. In a Git folder the notebook runs from notebooks/, so src is one level up.
import os
import sys

src_path = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if src_path not in sys.path:
    sys.path.insert(0, src_path)

from streamhouse.simulator import (  # noqa: E402
    DEFAULT_SITES,
    FaultConfig,
    FleetSimulator,
    batch_filename,
    build_fleet,
    write_batch,
)

# COMMAND ----------

# Create the schema and landing Volume if they do not exist yet.
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")

if RESET_LANDING:
    # Only clears landing files. Bronze checkpoints (step 3) must be reset separately.
    dbutils.fs.rm(LANDING_DIR, recurse=True)
    print("Landing folder cleared.")

# COMMAND ----------

fleet = build_fleet(DEFAULT_SITES, devices_per_site=DEVICES_PER_SITE)
faults = FaultConfig(
    late_rate=float(dbutils.widgets.get("late_rate")),
    duplicate_rate=float(dbutils.widgets.get("duplicate_rate")),
    out_of_range_rate=float(dbutils.widgets.get("out_of_range_rate")),
    late_min_minutes=float(dbutils.widgets.get("late_min_minutes")),
    late_max_minutes=float(dbutils.widgets.get("late_max_minutes")),
)
sim = FleetSimulator(fleet=fleet, sites=list(DEFAULT_SITES), faults=faults, seed=SEED)

print(f"{len(DEFAULT_SITES)} sites, {len(fleet)} devices")
print(f"~{len(fleet) * NUM_BATCHES:,} readings over ~{NUM_BATCHES * INTERVAL_SECONDS / 60:.1f} min")

# COMMAND ----------

# The stream: one file per batch, every INTERVAL_SECONDS. Interrupt the cell to stop early.
import time
from datetime import datetime, timezone

totals = {"readings": 0, "late": 0, "duplicates": 0, "out_of_range": 0}

for batch_no in range(1, NUM_BATCHES + 1):
    started = time.monotonic()
    now = datetime.now(timezone.utc)

    readings, stats = sim.next_batch(now)
    path = write_batch(readings, LANDING_DIR, batch_filename(now, batch_no))

    for key in totals:
        totals[key] += getattr(stats, key)
    print(
        f"[{batch_no:>4}/{NUM_BATCHES}] {os.path.basename(path)}  "
        f"rows={stats.readings} late={stats.late} dup={stats.duplicates} bad={stats.out_of_range}"
    )

    if batch_no < NUM_BATCHES:
        time.sleep(max(0.0, INTERVAL_SECONDS - (time.monotonic() - started)))

print("Done:", totals)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check what landed
# MAGIC A quick batch read to confirm the files are valid JSON and the faults are there.

# COMMAND ----------

from pyspark.sql import functions as F

df = spark.read.json(LANDING_DIR).withColumn("file_time", F.col("_metadata.file_modification_time"))
print("files:", len(dbutils.fs.ls(LANDING_DIR)), " rows:", df.count())

dupes = df.groupBy("device_id", "event_time").count().filter("count > 1").count()
# Late = event_time more than 5 minutes older than the file it arrived in.
late = df.filter(F.to_timestamp("event_time") < F.col("file_time") - F.expr("INTERVAL 5 MINUTES")).count()
bad = df.filter(
    (F.col("power_kw") < 0) | ~F.col("voltage_v").between(180, 280) | ~F.col("temp_c").between(-40, 90)
).count()
print(f"duplicate keys: {dupes}  late (>10 min old): {late}  out-of-range: {bad}")
display(df.orderBy(F.desc("event_time")).limit(20))
