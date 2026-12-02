# Shipping Lakehouse Notebook Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Databricks notebook that lands chokepoint transits as Delta tables, rebuilds `route_shift.episodes` in Spark SQL and proves it matches, adds a chokepoint early-flag model, and shows streaming ingest.

**Architecture:** Two small modules next to the notebook carry the logic that tests can pin: `route_shift_spark.py` (the Spark SQL rebuild of `measure` / `transfers`) and `flag_eval.py` (numpy-only scoring of the flag model). The notebook does I/O, the model fit, MLflow, streaming and charts, and imports `EPISODES` and the reference functions from `src.ml.route_shift.episodes` unchanged.

**Tech Stack:** PySpark (Spark Connect on Serverless; local 3.5.3), Delta / Unity Catalog, Structured Streaming, Spark ML, MLflow, polars (for the reference module), numpy, pandas, Plotly, huggingface_hub.

**Spec:** `docs/superpowers/specs/2026-12-02-shipping-lakehouse-notebook-design.md`

## Global Constraints

- Free Edition Serverless only, no cost. HF `ZanderL1337/shipping-data-pipeline` read with `huggingface_hub`; revision widget (default `main`), resolved sha printed.
- Schema `workspace.shipping`; widgets `catalog`, `schema`, `write_delta`, `hf_revision`.
- `src/ml/route_shift/` and `src/ml/disruption_warning/` are not modified.
- Spark vs Python match: every `change`, `noise`, `z`, `before` (absolute tolerance 1e-9), `method`, `weeks_seen`, `settled`, `half_weeks`, `most_weeks` (exact) and transfer `ratio` (1e-9, NaN equals NaN) - a hard `assert`.
- Model splits: fit < 2022-07-04; band from errors on 2022-07-04 .. 2023-07-02; refit < 2023-07-03; evaluate from 2023-07-03. Lower band = 2.5% error quantile; flag only drops.
- Event windows = `Episode.affected()` for `Episode.chokepoints()`; test episodes: panama_drought, red_sea, hormuz, bab_2026, suez_return. False-flag rate over all 28 chokepoints; every out-of-window flag printed.
- Register `workspace.shipping.chokepoint_forecaster`.
- Must run locally (pyspark 3.5.3, `write_delta=no`). No `QUALIFY`; no `DataFrame.cache()` on serverless.
- No columns named `year` or `month`.
- CI: `uv run ruff check .` (line length 100; E F I N W UP), `uv run mypy src/`, `uv run python -m pytest tests/ -x -q` must all pass. Add `"notebooks/databricks/*.py" = ["E501"]` to `[tool.ruff.lint.per-file-ignores]`.
- Local smoke runner: `C:\Users\zande\.venvs\dbx-smoke\Scripts\python.exe C:\Users\zande\PycharmProjects\work-notes\cross-pipeline\tools\databricks_smoke.py <notebook> --png-dir <dir>` (built by the consumer-goods plan's Task 1; it must exist before Task 3 here). Add `polars` to that venv if missing.

## Review Focus

1. A (chokepoint, ship type) with gaps in the weekly grid (part weeks dropped) - baseline needs >= 4 of 8 weeks known, offsets beyond the data are NULL, same as the reference.
2. An episode with fewer than 13 weeks seen (suez_return, bab_2026) - uses the newest 3 weeks, matching the reference.
3. A chokepoint with no valid placebo starts - noise NaN, method chosen as in `_nan_last` (NaN loses; tie -> raw).
4. Spark ML or registration missing on Serverless - fallback engine runs, engine printed, notebook continues.
5. A streaming re-trigger with no new files - 0 rows ingested, no duplicate rows.

---

### Task 1: `route_shift_spark.py` - `measure` and `transfers` in Spark SQL

**Files:**
- Create: `notebooks/databricks/route_shift_spark.py`
- Test: `tests/ml/test_route_shift_spark.py` (`pytest.importorskip("pyspark")` at module top, so CI skips it; adds `notebooks/databricks` to `sys.path`)
- Modify: `pyproject.toml` (the per-file ignore above)

**Interfaces:**
- Consumes: `src.ml.route_shift.episodes` constants and `Episode`.
- Produces:
  - `weekly_transits_sql(spark, daily_view: str) -> DataFrame` - columns `week_start DATE, chokepoint STRING, ship_type STRING, transits DOUBLE`; same rule as `episodes.weekly_transits` (dedup keeps the last row per (chokepoint_name, transit_date) by `ingested_at`, Monday weeks, only 7-day weeks, long format via `stack`).
  - `measure_sql(spark, weekly_view: str, episodes: Sequence[Episode]) -> DataFrame` - the same columns and semantics as `episodes.measure`.
  - `transfers_sql(spark, measured_view: str, episodes: Sequence[Episode]) -> DataFrame` - same as `episodes.transfers`.
  - `assert_frames_match` as described in Step 1 (also used by the notebook).
  - Every intermediate is a named temp view built by one readable SQL statement (`rs_grid`, `rs_baseline`, `rs_placebo_starts`, `rs_noise`, `rs_method`, `rs_paths`, ...). Episodes enter as a small DataFrame built from the dataclasses (name, start, route/alternative role per chokepoint, affected lo/hi).

- [ ] **Step 1: Write the failing tests.** Reuse `_daily`, `FIRST`, `STEP` from `tests/ml/test_route_shift.py` (import them). A module-scoped local SparkSession fixture (`local[2]`, `SPARK_LOCAL_HOSTNAME=localhost`, shuffle partitions 2, UI off).

```python
def test_weekly_transits_sql_matches_reference(spark):      # _daily A/B 5 years + a duplicated day with a newer ingested_at
def test_measure_sql_matches_reference_on_a_route_switch(spark):   # same data and Episode as test_measure_finds_a_route_switch...
def test_measure_sql_matches_reference_with_gaps_and_short_episode(spark):
    # drop 3 random days (-> part weeks dropped) and add a second Episode starting 6 weeks before the data ends
def test_transfers_sql_matches_reference(spark):
```

Each compares to the polars reference with `route_shift_spark.assert_frames_match(spark_df, polars_df, keys, tol=1e-9) -> tuple[int, float]` (returns rows compared and max abs diff; sorts by keys, checks the column set, NaN/None equality, exact match for non-float columns and the tolerance for floats).

- [ ] **Step 2: Run them and see them fail.** With the smoke venv (it has pyspark): `C:\Users\zande\.venvs\dbx-smoke\Scripts\python.exe -m pytest tests/ml/test_route_shift_spark.py -v` from the repo root -> ImportError. (Install `polars` and `pytest` into the venv first if missing.)
- [ ] **Step 3: Implement.** Translation notes the reference fixes, which the SQL must reproduce:
  - Grid: global first..last `week_start` from the weekly table; `week_idx = datediff(week_start, first) / 7`; every (chokepoint, ship_type) spans the whole grid, with NULL for missing weeks.
  - `baseline(i)` = AVG of `x` at `i-10 .. i-3`, NULL unless >= 4 are non-NULL. `change(i, o, seasonal)` = `x[i+o] - baseline(i)`, minus `x[i-52+o] - baseline(i-52)` when seasonal.
  - Placebo starts per (chokepoint, ship_type, seasonal): `i` from `back = 10 (+52 if seasonal)` to `n - 1 - 26`, kept if `[week[i-back], week[i+26]]` overlaps no `affected()` range of an episode containing that chokepoint (strict comparisons as in `placebo_starts`).
  - `mean_over` keeps a start only if >= `max(1, len(offsets) // 2)` offsets are non-NULL; noise = sqrt(mean of squares) over the kept starts, NaN if none.
  - Method: compare noise over `SETTLED` for raw vs seasonal; NaN counts as +inf; tie -> raw.
  - Per episode: path offsets 0..26; `seen` = last non-NULL offset + 1; weeks = `SETTLED` if `seen > 13`, else `max(0, seen-3) .. seen-1`; noise recomputed over those weeks on the method's placebos; `z = change / noise` when noise > 0.
  - Timing: smoothed path = AVG over offsets `o-1 .. o+1` ignoring NULLs (`ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING`); `half_weeks` / `most_weeks` = first offset with `sign(change) * smooth >= 0.5 / 0.9 * |change|`, only when `|z| >= 2`.
- [ ] **Step 4: Run the tests** until green; then `uv run ruff check .` and `uv run python -m pytest tests/ -x -q` (the new file is skipped there).
- [ ] **Step 5: Commit** - "Rebuild route_shift measurement in Spark SQL, tested against the reference".

### Task 2: `flag_eval.py` - scoring the early-flag model (numpy only)

**Files:**
- Create: `notebooks/databricks/flag_eval.py`
- Test: `tests/ml/test_flag_eval.py` (runs in CI; numpy + stdlib only)

**Interfaces:**
- Produces:
  - `lower_band(errors: np.ndarray, q: float = 0.025) -> float` - `np.nanquantile`.
  - `event_windows(episodes: Sequence[Episode], names: Sequence[str]) -> dict[str, list[tuple[date, date]]]` - chokepoint -> affected ranges, for the named episodes only.
  - `outside_windows(chokepoints: Sequence[str], weeks: Sequence[date], windows: dict[str, list[tuple[date, date]]]) -> np.ndarray` - bool per row; a week is inside if `lo <= week <= hi`.
  - `false_flag_rate(flagged: np.ndarray, outside: np.ndarray) -> tuple[float, int, int]` - (rate, flags outside, weeks outside).
  - `first_flags(chokepoints, weeks, flagged, episodes, names) -> list[dict]` - per (episode, chokepoint): `episode, chokepoint, start, first_flag (date | None), weeks_after_start (int | None)`, searching from `affected()[0]` to `affected()[1]`.

- [ ] **Step 1: Failing tests:** band of `arange(1, 1001)` at 0.025 equals `np.quantile`; NaNs ignored; inside/outside on the boundary days (lo and hi count as inside); a chokepoint not in any window is always outside; `false_flag_rate` on a hand-built 10-row case gives (0.25, 2, 8); `first_flags` finds a flag 2 weeks after start (2), one 3 weeks before start inside the lead window (-3), and None when no flag.
- [ ] **Step 2: Run -> fail** (`uv run python -m pytest tests/ml/test_flag_eval.py -v`).
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run -> pass;** `uv run ruff check .`.
- [ ] **Step 5: Commit** - "Add scoring helpers for the chokepoint early-flag model".

### Task 3: Notebook - setup, bronze/silver/gold, streaming ingest

**Files:**
- Create: `notebooks/databricks/shipping_lakehouse.py`

**Interfaces:**
- Consumes: `route_shift_spark.weekly_transits_sql`.
- Produces tables / views (via `N()`, `sql()`, `land()` copied from `str-housing-pipeline/notebooks/databricks/str_housing_lakehouse.py` lines 77-195): `bronze_transits`, `bronze_profiles`, `bronze_port_weekly` (+ `_source_file`, `_hf_revision`, `_loaded_at`); `silver_transits` (only `source = 'imf_portwatch'`, last `ingested_at` per key via `ROW_NUMBER`, CHECK `n_total >= 0`, no `partition_date`); `gold_weekly_transits` (the `weekly_transits_sql` output, clustered by `chokepoint`); `bronze_transits_stream`.
- Path setup: `sys.path` gets the notebook folder (`os.getcwd()`) and the repo root (`os.path.abspath(os.path.join(os.getcwd(), "..", ".."))`).

- [ ] **Step 1: Header markdown** (question, what's rebuilt from `route_shift`, lineage diagram, section list, "run on Serverless"); `%pip install -q "plotly>=5.22" "polars>=1.0" "mlflow-skinny[databricks]>=2.16"`; restart cell; setup with widgets, revision sha, downloads.
- [ ] **Step 2: Bronze, silver, gold** with data-quality gates as `assert`s: 28 chokepoints; no duplicate (chokepoint, transit_date) in silver; gold weeks all Mondays.
- [ ] **Step 3: Streaming section.** Split silver's daily rows into 3 arrival batches (history up to max date - 14 days; then two 7-day batches); write each as a parquet file into the landing folder (`/Volumes/{catalog}/{schema}/landing/transits/`, after `CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.landing`; locally a scratch temp dir). After each file arrives, run `readStream` (explicit schema) -> `writeStream` with `trigger(availableNow=True)` and a checkpoint in the same volume, into `bronze_transits_stream` (Delta table; locally a parquet sink path read back as a view). Print rows ingested per trigger; run one extra trigger with no new file and assert 0 new rows; assert the streamed table's row count and key set equal silver's. Skip with a printed reason when on Databricks with `write_delta=no`.
- [ ] **Step 4: Smoke-run** with the runner. Expected: all cells OK; the trigger counts sum to silver's row count, and the last trigger is 0.
- [ ] **Step 5: Commit** - "Notebook: land transits, medallion tables, streaming ingest replay".

### Task 4: Notebook - rerouting rebuilt and matched, Hormuz ports lens

**Files:**
- Modify: `notebooks/databricks/shipping_lakehouse.py`

**Interfaces:**
- Consumes: `route_shift_spark.measure_sql`, `transfers_sql`; `src.ml.route_shift.episodes.EPISODES`, `weekly_transits`, `measure`, `transfers`.
- Produces: `gold_episode_shifts` (the `measure_sql` output) and `gold_transfers`.

- [ ] **Step 1: Episodes table** shown from `EPISODES` (name, label, start, route, alternatives, note).
- [ ] **Step 2: Spark measurement**, then the reference: `silver_transits` -> polars -> `episodes.weekly_transits` -> `measure` / `transfers`; compare with `route_shift_spark.assert_frames_match` (keys `episode, chokepoint, ship_type`; transfers keys `episode, ship_type`). Print "Spark matches route_shift: N rows, max abs diff X".
- [ ] **Step 3: Headline**: tiles for the Red Sea transfer ratio by ship type (container, tanker, dry_bulk, total) with noise; a chart of weekly Suez vs Cape transits around 2023-12-18; the episode change table (z, method, half/most weeks) for the main types.
- [ ] **Step 4: Hormuz**: its change at Hormuz from the measurement, then the ports lens - `bronze_port_weekly` calls since 2025-10-01 for ports inside the Gulf vs outside (Oman, UAE east coast, Saudi Red Sea coast), split by longitude and iso3 as in EDA notebook section 5d (cells 58-60 of `notebooks/shipping_eda.ipynb`; copy its rules and cite them).
- [ ] **Step 5: Smoke-run** (the match assert must pass on real data); **commit** - "Notebook: route episodes in Spark, matched to route_shift".

### Task 5: Notebook - early-flag model, MLflow, closing

**Files:**
- Modify: `notebooks/databricks/shipping_lakehouse.py`; `README.md` (a short "Notebooks" line listing both notebooks, under the ML projects section)

**Interfaces:**
- Consumes: `gold_weekly_transits` (ship_type `total`); `flag_eval.*`; `EPISODES`.
- Produces: `gold_flag_features`, `gold_flag_scores(chokepoint, week_start, actual, forecast, error, flagged, outside)`, registered model `chokepoint_forecaster`.

- [ ] **Step 1: Features** in Spark SQL by self-join on `week_idx` (not `LAG`, so gaps stay gaps): target `log1p(transits)`, lags 1-4 and 52, `weekofyear`, chokepoint. Rows with a NULL target or lag 1 are dropped; other NULL lags are filled with lag 1 and an indicator column is set.
- [ ] **Step 2: Fit per the splits** (Global Constraints) with a Pipeline `StringIndexer -> OneHotEncoder -> VectorAssembler -> GBTRegressor(seed=42)`; fall back to scikit-learn `HistGradientBoostingRegressor(random_state=42)` on pandas as in `ctgov_lakehouse.py` lines 730-736; print the engine. Seasonal-naive baseline = lag 52. Report MAE and RMSE (log scale) for both, overall and per chokepoint group, on the test period.
- [ ] **Step 3: Flags and evaluation** with `flag_eval`: band from the validation errors; `gold_flag_scores`; the first-flag table per test episode and chokepoint; the false-flag rate with its counts; the table of every out-of-window flag. Chart: Suez and Hormuz actual vs forecast with the band and flags.
- [ ] **Step 4: MLflow** (experiment `/Users/<me>/shipping_chokepoint_flags`, local file store as in ctgov lines 800-808): params (splits, features, engine, band quantile), metrics (MAE/RMSE model vs naive, false-flag rate, n flags), figures, the first-flag table as CSV. Log the fitted model (`mlflow.spark.log_model` for Spark ML, `mlflow.sklearn.log_model` for the fallback) and register as `N("chokepoint_forecaster")` with `set_registry_uri("databricks-uc")` on Databricks only, inside try/except with the outcome printed.
- [ ] **Step 5: Closing section** "What the data does and doesn't say": the matched transfer ratios, what the flag model caught and how late, the false-flag rate, a link to `src/ml/disruption_warning/README.md` for port-level warnings, and limits (PortWatch revises recent days; one model across very different chokepoints).
- [ ] **Step 6: Full smoke run** with PNGs and look at each one; then `uv run ruff check .`, `uv run mypy src/`, `uv run python -m pytest tests/ -x -q`. Expected: all pass.
- [ ] **Step 7: Commit.** **Ask the user before pushing** (public repo; CI's lint gates the daily data run). After the push: `databricks repos update` for `/Repos/zander.s.luke@gmail.com/ShippingDataPipeline` (`MSYS_NO_PATHCONV=1` in Git Bash), and tell the user to Run all on Serverless.
