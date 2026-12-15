# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Site dimension (Type 2 SCD)
# MAGIC
# MAGIC `dim_site` describes each solar site (capacity, location, commissioned date) and keeps
# MAGIC **history**: when a site changes, the old row is closed and a new row is added.
# MAGIC
# MAGIC | column | meaning |
# MAGIC |---|---|
# MAGIC | `site_sk` | surrogate key: a new number for every *version* of a site |
# MAGIC | `site_id` | business key: the same for all versions of a site |
# MAGIC | `valid_from`, `valid_to` | when this version was true (`9999-12-31` = still true) |
# MAGIC | `is_current` | true for the latest version only |
# MAGIC
# MAGIC Every update is two moves: **1. expire** the current row of each changed site,
# MAGIC **2. insert** a new current row for each changed or brand-new site.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "streamhouse")
dbutils.widgets.text("devices_per_site", "4")  # must match the simulator
dbutils.widgets.dropdown("reset_table", "false", ["false", "true"])

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
DEVICES_PER_SITE = int(dbutils.widgets.get("devices_per_site"))
RESET_TABLE = dbutils.widgets.get("reset_table") == "true"

DIM = f"{CATALOG}.{SCHEMA}.dim_site"
print(f"Dimension table: {DIM}")

# COMMAND ----------

# Make `src/` importable (same as notebook 01).
import os
import sys

src_path = os.path.abspath(os.path.join(os.getcwd(), "..", "src"))
if src_path not in sys.path:
    sys.path.insert(0, src_path)

from streamhouse.sites import site_source_rows  # noqa: E402

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the table

# COMMAND ----------

if RESET_TABLE:
    spark.sql(f"DROP TABLE IF EXISTS {DIM}")
    print("dim_site dropped.")

# site_sk is filled in automatically (IDENTITY), so inserts never mention it.
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {DIM} (
        site_sk           BIGINT GENERATED ALWAYS AS IDENTITY,
        site_id           STRING NOT NULL,
        capacity_kw       DOUBLE,
        location          STRING,
        commissioned_date DATE,
        valid_from        TIMESTAMP,
        valid_to          TIMESTAMP,
        is_current        BOOLEAN
    )
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The SCD2 logic (your part)
# MAGIC
# MAGIC `apply_scd2(rows, effective_from)` compares `rows` (what the source says *now*) with the
# MAGIC current rows of `dim_site` and applies the two moves.
# MAGIC
# MAGIC - The source rows are available in SQL as a temporary view called **`site_source`**,
# MAGIC   with columns `site_id, capacity_kw, location, commissioned_date`.
# MAGIC - `effective_from` is the moment the change became true, e.g. `2026-12-14 15:00:00`.
# MAGIC - Inside the f-strings you can use `{DIM}` for the table name and
# MAGIC   `TIMESTAMP '{effective_from}'` for the time.

# COMMAND ----------

SOURCE_SCHEMA = "site_id STRING, capacity_kw DOUBLE, location STRING, commissioned_date DATE"


def apply_scd2(rows: list[dict], effective_from: str) -> None:
    # Put the source rows where SQL can see them, as the view `site_source`.
    spark.createDataFrame(rows, SOURCE_SCHEMA).createOrReplaceTempView("site_source")

    # ------------------------------------------------------------------
    # MOVE 1: EXPIRE the current row of every site whose details changed.
    #
    # Write a MERGE INTO {DIM} AS d USING site_source AS s ...
    #   1. ON: match a source row to the *current* dimension row of the same site
    #          (two conditions joined with AND).
    #   2. WHEN MATCHED AND <something changed>:
    #          compare capacity_kw, location and commissioned_date between d and s
    #          (any one different is a change, so join the comparisons with OR).
    #   3. THEN UPDATE SET: close the row. Which two columns change, and to what?
    #
    # Sites that did not change must not be touched. New sites have no match, so
    # MOVE 1 ignores them.
    # ------------------------------------------------------------------

    # d is the current one, where s is the incoming.
    expire_sql = f"""
    MERGE INTO {DIM} AS d
    USING site_source AS s
    ON d.site_id = s.site_id AND d.is_current = true
    WHEN MATCHED AND (d.capacity_kw <> s.capacity_kw
                      OR d.location <> s.location
                      OR d.commissioned_date <> s.commissioned_date)
        THEN UPDATE SET d.is_current = false, d.valid_to = TIMESTAMP '{effective_from}'
    """

    # ------------------------------------------------------------------
    # MOVE 2: INSERT a new current row for every changed or brand-new site.
    #
    # Key insight: after MOVE 1, a changed site has NO current row any more,
    # exactly like a brand-new site. So "needs a new row" means
    # "is in site_source but has no current row in {DIM}".
    #
    # Write an INSERT INTO {DIM} (column list, without site_sk) SELECT ...
    #   1. FROM site_source s LEFT JOIN {DIM} d ON <same site AND d is current>
    #   2. WHERE <the join found nothing>   (hint: which column would be NULL?)
    #   3. SELECT the four source columns, then valid_from, valid_to, is_current
    #      (what values does a brand-new current version get?)
    # ------------------------------------------------------------------

    insert_sql = f"""
        INSERT INTO {DIM}
            (site_id, capacity_kw, location, commissioned_date, valid_from, valid_to, is_current)
        SELECT s.site_id, s.capacity_kw, s.location, s.commissioned_date, 
                TIMESTAMP '{effective_from}', TIMESTAMP '9999-12-31', true
        FROM site_source s
        LEFT JOIN {DIM} d ON s.site_id = d.site_id AND d.is_current = true
        WHERE d.site_id IS NULL
    """

    for name, sql in (("MOVE 1 (expire)", expire_sql), ("MOVE 2 (insert)", insert_sql)):
        if "TODO" in sql:
            raise NotImplementedError(f"Fill in {name} first.")
        result = spark.sql(sql)
        print(name, "->", result.collect())  # rows affected / inserted


# COMMAND ----------

# MAGIC %md
# MAGIC ## First load
# MAGIC The same logic handles the first load: the table is empty, so every site is "brand new".
# MAGIC `effective_from` is set far in the past so that every reading the simulator has
# MAGIC written already falls inside the first version.

# COMMAND ----------

source_today = site_source_rows(devices_per_site=DEVICES_PER_SITE)

if spark.table(DIM).count() == 0:
    apply_scd2(source_today, effective_from="2020-01-01 00:00:00")
else:
    print("dim_site already loaded; skipping first load.")

display(spark.table(DIM).orderBy("site_id", "valid_from"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## A change: SITE-ES-01 is re-rated (+100 kW)
# MAGIC Expected result: SITE-ES-01 has **two** rows (old one closed, new one current);
# MAGIC every other site still has one row. Running this cell again changes nothing,
# MAGIC because the source already matches the current row.

# COMMAND ----------

from datetime import datetime, timezone  # noqa: E402

source_after_upgrade = [
    {**row, "capacity_kw": row["capacity_kw"] + 100} if row["site_id"] == "SITE-ES-01" else row
    for row in source_today
]
now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

apply_scd2(source_after_upgrade, effective_from=now)
display(spark.table(DIM).orderBy("site_id", "valid_from"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks
# MAGIC Two rules every Type 2 dimension must follow.

# COMMAND ----------

# Rule 1: exactly one current row per site.
bad_current = spark.sql(f"""
    SELECT site_id, COUNT(*) AS current_rows
    FROM {DIM}
    WHERE is_current
    GROUP BY site_id
    HAVING COUNT(*) <> 1
""")

# Rule 2: versions of the same site never overlap in time.
overlaps = spark.sql(f"""
    SELECT a.site_id, a.site_sk, b.site_sk
    FROM {DIM} a
    JOIN {DIM} b
      ON a.site_id = b.site_id
     AND a.site_sk < b.site_sk
     AND a.valid_from < b.valid_to
     AND b.valid_from < a.valid_to
""")

print("sites without exactly one current row:", bad_current.count())
print("overlapping versions:", overlaps.count())
assert bad_current.count() == 0 and overlaps.count() == 0, "SCD2 rules broken - check MOVE 1 and MOVE 2"
print("dim_site passes both SCD2 checks.")
