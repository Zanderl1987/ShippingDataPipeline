# Shipping lakehouse notebook: design

Date: 2026-12-02. Status: approved (revised the same day; see "Revision" below).

## Intent

A Databricks notebook, `notebooks/databricks/shipping_lakehouse.py`, that is an interview
portfolio piece. It shows platform skills (Delta tables in Unity Catalog, Spark SQL, Spark ML,
MLflow, Structured Streaming) applied to one question a hiring manager can follow in a minute:

> When a shipping chokepoint is disrupted, how much traffic moves to other routes, and could
> weekly transit counts have flagged the disruption early?

It sits beside `notebooks/shipping_eda.ipynb` (DuckDB, broad tour), which stays unchanged.

Siblings with the same structure: `str-housing-pipeline/notebooks/databricks/str_housing_lakehouse.py`
and `ClinicalTrialsGovParser/notebooks/databricks/ctgov_lakehouse.py`. Reuse their setup-cell
pattern (widgets, `N()`, `sql()`, `land()`, chart theme, `tiles()`, `ON_DATABRICKS` local fallback).

## Revision (2026-12-02, user decision)

The repo already answers the rerouting half in Python: `src/ml/route_shift/episodes.py`
measures every route episode against an 8-week pre-window with a placebo-based noise level, and
`transfers()` gives the alternative-route gain per ship lost. The first draft of this design
invented its own baseline and dates, which would have published different numbers for the same
events. The user chose to **rebuild that measurement in Spark and check it matches the Python
module**, the way the STR notebook reproduces its pipeline's result. The first draft's Delta
feature (Change Data Feed) is already shown in the ctgov notebook, so it is replaced by
Structured Streaming.

## Goals

1. Land `chokepoint_transits` (and `chokepoint_profiles`, `port_weekly`) from Hugging Face into
   bronze / silver / gold Delta tables in `workspace.shipping`, with lineage columns, constraints
   and table comments.
2. **Rerouting, rebuilt in Spark SQL.** Reproduce `episodes.weekly_transits`, `measure` and
   `transfers` with Spark SQL window functions and joins over a week index: the same `EPISODES`,
   the same constants (`PRE_WEEKS`, `GAP_WEEKS`, `AFTER_WEEKS`, `SETTLED`, `LATEST_WEEKS`,
   `SIGNIFICANT`, `LEAD_WEEKS`, `YEAR`), the same placebo-start rule and raw-vs-seasonal choice.
   The notebook then runs the Python module on the same rows and asserts that every `change`,
   `noise`, `z`, `method` and transfer `ratio` matches (absolute tolerance 1e-9). The headline
   comes from those matched numbers: the Red Sea Cape-gain-per-Suez-ship-lost ratio by ship type.
3. **Hormuz** is shown from the same measurement (route-only episode, no sea alternative), plus
   the ports lens from EDA section 5d: `port_weekly` calls at Gulf ports inside the strait versus
   outside it.
4. **Early flag (new, not in the repo).** A Spark ML `GBTRegressor` forecasting next week's mean
   daily transits per chokepoint (total ships). A week is flagged when the actual falls below the
   forecast band. Report: (a) error versus a seasonal-naive baseline (same week last year), (b)
   the first flagged week for each test episode, against its `start`, (c) the false-flag rate.
   Log to MLflow and register it as `workspace.shipping.chokepoint_forecaster`.
5. **Structured Streaming ingest.** Replay the pinned snapshot as three arrival batches of daily
   files (history up to 14 days before the newest date, then two 7-day batches) into a landing
   folder (a UC volume on Databricks), and ingest them with `readStream` and
   `Trigger.AvailableNow` plus a checkpoint. Show that a second trigger with no new files ingests
   0 rows, and that the streamed table equals the batch-loaded bronze. Label it a replay.
6. A closing "what the data does and doesn't say" section.

## Non-goals

- AIS positions, vessel tracks, US trade, grain and oil sections (EDA covers them).
- Changing `src/ml/route_shift` or `src/ml/disruption_warning`. The notebook imports from
  `route_shift.episodes` (the reference implementation and the `EPISODES` list) and doesn't edit it.
- Port-level warnings: `src/ml/disruption_warning` already does that with LightGBM. The notebook
  mentions it in one line and links its README.

## Anti-goals (fail even if it runs)

- Spark numbers that differ from the Python module's. The match is a hard `assert`, not a chart.
- A model that saw the future: no random split, no features from after the forecast week, no band
  fitted on test weeks.
- Counting an unlisted event as noise without showing it: every out-of-window flag is listed.
- Presenting it as finished before one Serverless run with saved outputs.

## Data (checked live 2026-12-02, HF `ZanderL1337/shipping-data-pipeline`)

| Table | Rows | Use |
|---|---|---|
| `chokepoint_transits` | 80,920 (28 chokepoints, daily 2019-01-01 to 2026-11-29) | everything; filter `source = 'imf_portwatch'`, keep the last `ingested_at` per (chokepoint, date), as `load_daily` does |
| `chokepoint_profiles` | 28 | names, coordinates for the map |
| `port_weekly` | 852,893 | Hormuz ports lens |

Episodes come from `route_shift.episodes.EPISODES` (single source of truth): ever_given
2021-03-22, panama_drought 2023-10-30, red_sea 2023-12-18, hormuz 2026-03-02, bab_2026
2026-07-20, suez_return 2026-08-24.

## Measurement rules for the early-flag model (fixed before looking)

- **Target and features:** mean daily total transits for the week (from the gold weekly table),
  log1p. Features: lags 1-4 and 52 of the same, week of year, chokepoint one-hot. One model for
  all chokepoints.
- **Fitting:** fit on weeks before 2022-07-04. Set the band from that fit's errors on 2022-07-04 to
  2023-07-02 (held out). Refit on everything before 2023-07-03, keep the band quantiles, and
  evaluate from 2023-07-03. One-sided lower band at the 2.5% error quantile (a 95% two-sided band;
  only drops are flagged).
- **Event windows** = each episode's `affected()` range, for the chokepoints in its
  `chokepoints()`. Test episodes: panama_drought, red_sea, hormuz, bab_2026, suez_return.
- **False-flag rate** = flagged chokepoint-weeks outside every window / all chokepoint-weeks
  outside the windows, over all 28 chokepoints in the test period. Print every out-of-window
  flag.
- **Forecast setting:** one week ahead using data through the previous week (lag 1 is known).

## Constraints

- Free Edition Serverless only, no cost. Read HF with `huggingface_hub`; pin the revision with a
  widget (default `main`) and print the resolved sha.
- The notebook adds the repo root to `sys.path` to import `src.ml.route_shift.episodes`; it needs
  `polars` (`%pip install`).
- Must run locally (pyspark 3.5.3, `write_delta=no`) for smoke testing. OSS Spark has no
  `QUALIFY`; serverless has no `DataFrame.cache()`.
- No columns named `year` or `month`.
- Repo CI runs `uv run ruff check .` over the whole repo (line length 100, rules E F I N W UP),
  `mypy src/` and `pytest tests/`; a lint failure blocks the daily data run. Add a per-file
  ignore for `notebooks/databricks/*.py` = `["E501"]` (same as the `.ipynb` rule), and pass the
  rest.
- The user runs it with Run all (`jobs/runs/submit` is disabled).

## Approaches considered

- **A. New lakehouse notebook per repo (picked).** B (more EDA sections) and C (cross-repo
  notebook) as in the first draft; C stays the next project.
- For the rerouting half: **rebuild route_shift in Spark and match it (picked)**; keep a separate
  baseline and explain the difference (rejected: two sets of numbers); drop rerouting and keep only
  the model (rejected: loses the headline).

## Left to the builder

- Chart list and section boundaries.
- How the Spark SQL is split into views (as long as each step is a readable query).
- GBT hyperparameters (keep defaults unless the validation slice shows a clear problem; record
  them in MLflow).
