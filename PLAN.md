# **Streamhouse: a real-time solar and energy monitoring pipeline**

A streaming lakehouse on **Databricks**: a fleet of solar sites streams sensor readings, and the pipeline keeps a live view of performance and faults, modelled as a **star schema**. Built on **Free Edition** with **Delta Lake** and **Structured Streaming**. CV-ready in one to two weeks.

## Business question

Across a fleet of solar sites streaming meter and sensor readings, which sites are underperforming or breaching safe limits right now, and how fast can that be flagged, even when some sensors report late or out of order? A daily report is too slow to catch a failing inverter; the aim is a live view that updates within minutes and raises alerts on the way in.

## What I will learn

The data engineering skills this project builds:

- **Event-time processing.** Windowed aggregates keyed on when a reading was taken, with watermarks to handle late and out-of-order sensor data.
- **Stateful streaming.** Rolling metrics, and detecting a sensor that has stopped reporting, which needs state kept across micro-batches.
- **Stream-static joins and deduplication.** Joining the live stream to static site metadata, and collapsing duplicate readings.
- **Dimensional modelling.** A star schema with a fact table and a slowly changing (Type 2) site dimension, the warehouse modelling that data platform roles screen for.
- **Delta Lake and orchestration on Databricks.** Medallion tables, data-quality expectations, and a scheduled Lakeflow job.

## Step by step

In order. Step 0 is today; each step builds on the last.

0. **Set up (today).** Create a Databricks Free Edition account with a personal email, open the workspace, and create a schema named `streamhouse`. Limits to know: serverless only, Python only, daily usage caps, so keep volumes small.
1. **Build the sensor simulator.** A Python script that every few seconds writes JSON files into a `landing/` Volume, one record per reading: `device_id`, `site_id`, `event_time`, `power_kw`, `voltage_v`, `temp_c`, `irradiance`. Have it deliberately emit some late readings (older `event_time`), some duplicates, and some out-of-range values, so later steps have faults to catch. This simulated feed is your stream.
2. **Site dimension (slowly changing).** Build the site dimension as a Type 2 SCD: `site_id`, `capacity_kw`, `location`, `commissioned_date`, plus `valid_from`, `valid_to` and `is_current`, so a change to a site (for example a re-rated capacity) keeps history instead of overwriting it. The stream joins the current row.
3. **Bronze, raw ingest.** Auto Loader (`cloudFiles`) reads the `landing/` folder into a bronze Delta table with a checkpoint and schema inference. Each run picks up only new files.
4. **Silver, clean, dedupe, validate.** Stream from bronze: type the fields, set a watermark on `event_time`, drop duplicate `(device_id, event_time)` rows, and apply data-quality expectations (voltage and temperature in range, non-null ids); send failures to a quarantine table. Enrich from the current site dimension.
5. **Star schema (warehouse modelling).** Model the warehouse as a star schema: a readings fact table keyed to the site dimension (step 2) and a date/time dimension, holding the measures (power, voltage, temperature). Keep the Type 2 join so each fact row points to the site version current when the reading was taken. This is the dimensional-modelling piece that roles like Tencent screen for.
6. **Gold, event-time windows.** From the fact table, per site per 5-minute event-time window: average and peak power, performance ratio (actual power over capacity), and counts of limit breaches, into a gold Delta table. This is the live performance view.
7. **Alerts.** From silver and gold, raise alerts: performance ratio below a threshold, voltage or temperature out of band, or a device gone silent (no readings within the watermark). Write to an alerts Delta table.
8. **Prove the streaming parts (the point).** Show that a late reading within the watermark updates its window, one beyond it is dropped, duplicates collapse, and gold refreshes within minutes of new files. These are the parts a batch job cannot show; capture screenshots.
9. **Orchestrate.** A Lakeflow job chaining bronze, silver, the star schema, gold and alerts on a schedule, for example every 5 to 10 minutes. Confirm one clean run.
10. **Dashboard and numbers.** A Databricks SQL dashboard: live performance by site, the alert feed, and quality metrics (late-event rate, quarantine rate, end-to-end latency). Record the numbers for the CV.
11. **Document.** A README with an architecture diagram (simulator → landing → bronze → silver → star schema → gold and alerts → dashboard), the quality rules, and how to run it.

## Done when

The bronze, silver, fact and dimension, gold and alerts tables exist; the site dimension keeps history as a Type 2 SCD; a new landing file flows through to gold and alerts on its own; a late reading updates the right window while one past the watermark is dropped; duplicates collapse; the Lakeflow job runs green on a schedule; and the dashboard and README are in place.

## CV bullet (fill in the numbers)

> Built a real-time solar-fleet monitoring pipeline on Databricks (medallion on Delta Lake, modelled as a star schema with a Type 2 site dimension) that ingests sensor readings with Auto Loader and computes event-time windowed performance with watermarks and late-data handling, processing **[NUMBER]** readings per run; added data-quality expectations and a stateful alerting layer that flagged **[NUMBER]** underperforming or silent sites, orchestrated as a scheduled Lakeflow job.

## Note

**Note.** The feed is simulated, which is normal for a streaming portfolio piece; say so plainly. Keep volumes small for Free Edition's daily limits. With the star schema, this one project covers both the Sembcorp streaming gap and Tencent's data-warehouse modelling box, though Tencent's Master's requirement and gaming domain still apply. If an Azure-named role needs it, a later half-day variant swaps the file feed for Azure Event Hubs and storage for ADLS Gen2.
