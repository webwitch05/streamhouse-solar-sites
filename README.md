# Streamhouse — real-time solar-fleet monitoring

A streaming lakehouse on Databricks (Free Edition): solar sites stream sensor readings into a
medallion pipeline (bronze -> silver -> star schema -> gold -> alerts) on Delta Lake, with a
live Databricks SQL dashboard.

**Status:** in progress. See [PLAN.md](PLAN.md) for the build plan.

## Stack
Databricks, Delta Lake, Structured Streaming (Auto Loader), Lakeflow, Databricks SQL, Python / PySpark.

## Layout
- `PLAN.md` — build plan (steps 0-11)
- `CLAUDE.md` — project brief for Claude Code
- `notebooks/` — Databricks notebooks (`.py` source format)
- `src/` — pure-Python helpers (simulator logic, transforms); unit-testable
- `tests/` — pytest tests

## Run
See `PLAN.md`: build notebooks under `notebooks/`, import into the Databricks workspace, run step by step.
