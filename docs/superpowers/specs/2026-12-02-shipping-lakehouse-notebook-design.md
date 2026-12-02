# Shipping lakehouse notebook: design

Date: 2026-12-02. Status: draft for approval.

## Intent

A Databricks notebook, `notebooks/databricks/shipping_lakehouse.py`, that is an interview
portfolio piece. It shows platform skills (Delta tables in Unity Catalog, Spark SQL, Spark ML,
MLflow, a Delta feature) applied to one question a hiring manager can follow in a minute:

> When a shipping chokepoint is disrupted, how much traffic moves to other routes, and could
> weekly transit counts have flagged the disruption early?

It sits beside the existing `notebooks/shipping_eda.ipynb` (DuckDB, broad tour, 128 cells),
which stays unchanged. This one is narrow and deep.

Siblings with the same structure already exist: `str-housing-pipeline/notebooks/databricks/str_housing_lakehouse.py`
and `ClinicalTrialsGovParser/notebooks/databricks/ctgov_lakehouse.py`. Reuse their setup cell
pattern (widgets, `N()`, `sql()`, `land()`, chart theme, `tiles()`, `ON_DATABRICKS` local fallback).

## Goals

1. Land the chokepoint tables from Hugging Face into bronze / silver / gold Delta tables in
   `workspace.shipping` with lineage columns, constraints and table comments.
2. Rerouting: measure the 2023-12 onward Red Sea diversion. Weekly transits at Bab el-Mandeb and
   Suez versus Cape of Good Hope, against each chokepoint's own seasonal baseline, split by vessel
   type (container, tanker, dry bulk) and by vessel count and capacity. Headline number: of the
   capacity that left Suez, what share shows up at the Cape.
3. Same lens on the 2026 Hormuz event (the EDA notebook's section 5d covers it; reuse its dates).
4. Early flag: a Spark ML model forecasting next week's transits per chokepoint, trained on data
   before 2023-07, evaluated after. A week is flagged when the actual falls outside the forecast
   band. Report: (a) forecast error versus a seasonal-naive baseline (same week last year), (b) in
   which week each known disruption was first flagged, (c) how often flags fire in calm periods
   (false-flag rate). Log params, metrics and the model to MLflow and register it as
   `workspace.shipping.chokepoint_forecaster`.
5. One Delta feature the three existing notebooks don't show: Change Data Feed on the silver
   transits table, with an incremental refresh that re-lands the last two weeks (the source
   revises recent days) and reads the change feed to show exactly which rows changed.
6. A closing "what the data does and doesn't say" section.

## Non-goals

- AIS positions, vessel tracks, US trade, grain and oil sections. The EDA notebook covers them,
  and `vessel_tracks_us` is 1 GB.
- Causal claims about why ships rerouted. This is measurement plus a forecast check.
- A new pipeline or new collectors. Read only what the pipeline already publishes to HF.

## Anti-goals (fail even if it runs)

- A model that looks good only because it saw the future: no random train/test split, no
  features computed with data after the forecast week, no baseline fitted on the test period.
- A headline that only holds because of how it was measured. If the Cape absorbs much less than
  Suez lost, say so; don't pick a window or metric to make the story tidier.
- A notebook that has never run on Databricks presented as finished. It must be smoke-tested
  locally and then run once on Serverless with outputs saved before it goes on the resume.

## Data (checked live 2026-12-02, HF `ZanderL1337/shipping-data-pipeline`)

| Table | Rows | Use |
|---|---|---|
| `chokepoint_transits` | 80,920 (28 chokepoints, daily 2019-01-01 to 2026-11-29) | counts and capacity by vessel type |
| `chokepoint_profiles` | 28 | names, coordinates, top industries |
| `disruption_events` | 803 (GDACS-style: cyclones, floods, quakes; 5 "OT") | context layer on charts; not the labels |
| `chokepoint_daily` | 80,920 | pipeline's own 7-day and year-ago metrics; use to cross-check gold |
| `port_weekly` | 852,893 | Hormuz lens: Gulf ports inside vs outside the strait |

Known disruption dates, taken from the EDA notebook and kept as a small labelled list in the
notebook with a source for each:

| Date | Event | Chokepoints | Role |
|---|---|---|---|
| 2021-03-23 | Ever Given blocks Suez (6 days) | Suez | inside training data; sanity check only |
| 2023-11-19 | Red Sea attacks begin (Houthi seizure of Galaxy Leader) | Bab el-Mandeb, Suez, Cape | test event 1 |
| 2026-02-28 | Iran closes the Strait of Hormuz | Hormuz | test event 2 |
| 2026-04-13, 06-18, 07-08 | US blockade, reopening agreed, ceasefire collapses | Hormuz | annotations only |

## Constraints

- Free Edition Serverless compute only (no SQL warehouse; no cost). HF and PyPI are reachable from
  serverless; read HF with `huggingface_hub` into pandas, then `spark.createDataFrame`.
- Pin the HF dataset revision: a widget defaults to `main`, and the notebook prints the commit sha
  it resolved so a run can be reproduced.
- Must also run locally (pyspark 3.5.3, `write_delta=no`) for smoke testing, per the recipe in the
  sibling repos. OSS Spark has no `QUALIFY`; serverless has no `DataFrame.cache()`.
- Never name a column `year` or `month` (repo convention). HF tables carry `partition_date` and
  `ingested_at`; drop or rename in silver.
- Repo CI lints the whole repo, and a lint failure blocks the daily data run: the notebook must
  pass the repo's ruff config before it is pushed.
- `jobs/runs/submit` is disabled in this workspace: the user runs it with Run all.

## Approaches considered

- **A. New lakehouse notebook per repo (picked by the user).** Shows the Databricks side the EDA
  notebooks don't.
- B. Add sections to the existing EDA notebook. Rejected: already 128 cells, and more DuckDB
  doesn't show anything new.
- C. One cross-repo notebook (shipping disruptions into commodity and consumer prices). Deferred:
  the next project, built on this one and the consumer-goods notebook.

## Decided

- Location: `notebooks/databricks/shipping_lakehouse.py`, Databricks source format, in the existing
  `/Repos/.../ShippingDataPipeline` Git folder.
- Schema `workspace.shipping`. Widgets: catalog, schema, write_delta, hf_revision.
- Headline question and the four outputs in goal 4, as above.

## My calls (correct any)

- Weekly grain (Monday weeks) for gold and the model. Daily is too noisy for a disruption flag.
- Model: Spark ML GBTRegressor on log weekly transits, with features: lags 1-4 and 52, week of year,
  chokepoint id (one-hot). One model across all chokepoints. Forecast band: see the measurement
  rules below.
- Delta feature: Change Data Feed, because MERGE, constraints and time travel are already shown in
  the siblings.
- Charts: Plotly with the shared palette; one map of chokepoints sized by traffic.

## Measurement rules, fixed before looking (my calls, from the builder check)

- **Event windows.** Red Sea: 2023-11-19 to end of data, for Bab el-Mandeb, Suez and Cape of Good
  Hope. Hormuz: 2026-02-28 to end of data. Panama Canal drought restrictions: about 2023-08 to
  2024-09 (builder confirms the dates against the Panama Canal Authority's notices and cites them).
  Ever Given: 2021-03-23 to 2021-03-29.
- **False-flag rate** = flagged chokepoint-weeks outside every labelled window, divided by all
  chokepoint-weeks outside the windows, over all 28 chokepoints in the test period. Also print a
  table of every out-of-window flag, so an event that isn't on the list stays visible instead of
  being quietly counted as noise.
- **Model fitting.** Fit on weeks before 2022-07. Set the band from that fit's errors on 2022-07 to
  2023-06 (held-out weeks, so the band isn't too narrow). Then refit on everything before 2023-07,
  keep the band's quantiles, and evaluate from 2023-07 on. Band width is 95%, chosen now.
- **Rerouting share (headline).** Loss is measured at Suez, with Bab el-Mandeb shown alongside.
  Gain is measured at the Cape of Good Hope. Baseline: each chokepoint's mean for the same week
  of year over 2019, 2022 and 2023 up to 2023-11-18. 2020 (COVID) and 2021 (Ever Given and the
  backlog) are left out. "After" window: 2024-01-01 to 2026-02-27, ending before Hormuz.
  Headline in capacity (tonnage), with vessel counts beside it.
- **Hormuz lens.** No sea route replaces Hormuz, so the lens is ports: `port_weekly` calls at Gulf
  ports inside the strait versus outside (Oman, the UAE east coast, Saudi Red Sea coast), split by
  longitude as in EDA section 5d. That makes `port_weekly` required, not optional.
- **Change Data Feed demo.** Use real revisions. Land silver from an HF commit about a week older
  than the pinned revision, then MERGE the pinned revision, and read the change feed to show the
  rows inserted and updated. If those two commits show no updated rows, say so and show the
  inserts only. Don't plant fake changes.

## Left to the builder

- Exact chart list and section boundaries.
- Whether `port_weekly` also earns a place in the Red Sea story (it is required for Hormuz).
