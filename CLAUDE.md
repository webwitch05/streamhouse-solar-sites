# Streamhouse — project brief for Claude Code

Real-time solar-fleet monitoring pipeline on Databricks. Learning + portfolio project.
Follow PLAN.md (steps 0-11). Write code I can read and explain, not a black box.

## Environment (constraints)
- Databricks **Free Edition**: serverless only, **Python only** (no Scala, no RDDs, no
  classic compute, no cloud mounts), **daily usage caps** -> keep data small
  (a few hundred thousand rows total, split across files; never millions).
- Unity Catalog. Catalog/schema: `workspace` / `streamhouse` (confirm exact names, update here).
- Landing area is a **Volume**, e.g. `/Volumes/workspace/streamhouse/landing/`.

## How code reaches Databricks
- Deliverables are **Databricks notebooks** in source format (`.py` starting with
  `# Databricks notebook source`, cells split by `# COMMAND ----------`) under `notebooks/`,
  plus pure-Python helpers under `src/`. I import notebooks into the workspace (or deploy
  with the Databricks CLI).
- The **simulator must be a Databricks notebook** that writes JSON files straight into the
  landing Volume, so there is no local auth to set up. Keep its reusable logic in `src/`
  so it can be unit-tested.

## Record schema (one JSON object per reading)
- `device_id`  : string
- `site_id`    : string
- `event_time` : ISO-8601 timestamp (event time, used for windowing)
- `power_kw`   : float
- `voltage_v`  : float
- `temp_c`     : float
- `irradiance` : float (W/m^2)

## Faults the simulator must inject (parameterise the rates, ~5% each)
- Late / out-of-order events (an `event_time` well in the past)
- Duplicates (same `(device_id, event_time)` twice)
- Out-of-range values (negative power, impossible voltage/temperature)

## Repo layout
- `PLAN.md` build plan  ·  `notebooks/` Databricks notebooks  ·  `src/` testable helpers
- `tests/` pytest  ·  `.github/workflows/ci.yml` lint + test on push/PR

## Git conventions
- Commit per working step (simulator works -> commit; bronze ingests -> commit; ...).
- Conventional Commits: `feat:`, `fix:`, `docs:`, `chore:`, `test:`, `refactor:`.
- Push at the end of each session. Never commit data, checkpoints, `.env`, or tokens.

## Build order
Start with **Step 1 (the simulator)**. Then follow PLAN.md in order. Stop after each step
so I can run it in Databricks before continuing. Keep to Python, PySpark, Auto Loader,
Delta, Lakeflow, Databricks SQL; ask before adding other tools.

## How to work with me (teaching mode)
This is a project I am learning from. Teach, don't just deliver.
- Before each step: explain the concept in a few plain lines and why it is needed.
- After writing code: explain what it does and the key decisions; go line by line for anything non-obvious.
- End each step with 2-3 short questions that check I understood, and wait for my answers.
- Do not move to the next step until I confirm I understand this one.
- Prefer the simplest approach that teaches the concept over a clever one.
- Let me type the core concept code myself where it helps; scaffold the boilerplate.
