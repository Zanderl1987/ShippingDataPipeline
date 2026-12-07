# Databricks notebook source
# MAGIC %md
# MAGIC # Shipping chokepoints: where does traffic go when a route closes?
# MAGIC
# MAGIC When a shipping chokepoint is disrupted, how much traffic moves to other routes, and could weekly
# MAGIC transit counts have flagged the disruption early? This notebook rebuilds the chokepoint tables of
# MAGIC [`ShippingDataPipeline`](https://github.com/Zanderl1987/ShippingDataPipeline) as Delta tables in
# MAGIC Unity Catalog, then answers both halves of that question in Spark.
# MAGIC
# MAGIC The rerouting measurement is not new: the repo's `src/ml/route_shift/episodes.py` measures every
# MAGIC route episode (Ever Given, the Panama drought, the Red Sea attacks, Hormuz, and more) against an
# MAGIC 8-week baseline with a placebo-based noise level. Here it is **rebuilt in Spark SQL** and checked
# MAGIC against that Python module number for number, so the notebook and the repo publish the same results.
# MAGIC
# MAGIC | Source table | What it gives | Grain |
# MAGIC |---|---|---|
# MAGIC | `chokepoint_transits` | ships through 28 chokepoints, by ship type (IMF PortWatch) | day |
# MAGIC | `chokepoint_profiles` | names and coordinates of the chokepoints | chokepoint |
# MAGIC | `port_weekly` | port calls per port | week |
# MAGIC | `port_profiles` | port names, countries and coordinates | port |
# MAGIC
# MAGIC ```
# MAGIC  IMF PortWatch ──> pipeline (GitHub Actions) ──> Hugging Face dataset (pinned revision)
# MAGIC   this notebook:  bronze (raw copy + lineage) ──> silver (one row per chokepoint and day, constrained)
# MAGIC                   ──> gold (mean daily transits per chokepoint, ship type and week)
# MAGIC   replay:         daily files ──> landing volume ──> readStream / availableNow ──> bronze_transits_stream
# MAGIC ```
# MAGIC
# MAGIC **Sections**
# MAGIC 1. Bronze: land the Hugging Face tables with lineage columns
# MAGIC 2. Silver: PortWatch rows only, one row per chokepoint and day, a CHECK constraint
# MAGIC 3. Gold: weekly transits per chokepoint and ship type
# MAGIC 4. Streaming ingest: the same daily rows replayed as arriving files
# MAGIC 5. Route episodes: the rerouting measurement in Spark SQL, matched to `route_shift`
# MAGIC 6. The Red Sea: how many ships lost at Suez went round the Cape
# MAGIC 7. Hormuz: a closure with no way around, and the Gulf ports inside and outside it
# MAGIC 8. An early flag: a Spark ML forecast of next week's transits, and the weeks it flags
# MAGIC 9. MLflow: the run, its metrics and the registered model
# MAGIC 10. What the data does and doesn't say
# MAGIC
# MAGIC Run on **Serverless** compute (not a SQL warehouse). Widgets set the catalog, the schema, whether
# MAGIC tables are written to Unity Catalog or kept as session views, and the dataset revision to read.

# COMMAND ----------

# MAGIC %pip install -q "plotly>=5.22" "polars>=1.0" "mlflow-skinny[databricks]>=2.16" "huggingface_hub>=0.24" "scikit-learn>=1.2"

# COMMAND ----------

try:
    dbutils.library.restartPython()  # noqa: F821  (Databricks only)
except NameError:
    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup
# MAGIC Widgets, the Spark session, a chart theme, and small helpers. `sql()` runs Spark SQL with
# MAGIC `{table}` placeholders resolved to the full Unity Catalog name (or a session view when Delta
# MAGIC writes are off). The dataset revision is resolved to a commit sha and printed, so a rerun reads
# MAGIC exactly the same files. The repo root goes on `sys.path`, so the notebook imports the reference
# MAGIC Python module (`src.ml.route_shift.episodes`) and its Spark SQL rebuild (`route_shift_spark.py`,
# MAGIC next to this notebook).

# COMMAND ----------

import os
import shutil
import sys
import tempfile
import time
from datetime import date, datetime, timedelta, timezone
from functools import reduce

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import plotly.io as pio
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download
from plotly.subplots import make_subplots

ON_DATABRICKS = "dbutils" in globals()

if ON_DATABRICKS:
    dbutils.widgets.text("catalog", "workspace", "Catalog")  # noqa: F821
    dbutils.widgets.text("schema", "shipping", "Schema")  # noqa: F821
    dbutils.widgets.dropdown("write_delta", "yes", ["yes", "no"], "Write Delta tables")  # noqa: F821
    dbutils.widgets.text("hf_revision", "main", "Hugging Face revision")  # noqa: F821
    W = {k: dbutils.widgets.get(k) for k in ["catalog", "schema", "write_delta", "hf_revision"]}  # noqa: F821
    # toPandas() timestamps and the NTZ cast must not depend on the workspace time zone.
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # noqa: F821
else:
    W = {"catalog": "workspace", "schema": "shipping", "write_delta": "no", "hf_revision": "main"}
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[4]").appName("shipping_lakehouse")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "true")  # as on Serverless, so ANSI errors show up locally too
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.sql.shuffle.partitions", "8")
             # The route_shift view chain makes a large plan; its full text for the SQL UI
             # exhausts the local 1 GB driver heap, so cap the text, not the plan.
             .config("spark.sql.maxPlanStringLength", str(1_000_000))
             .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false").getOrCreate())

from pyspark.sql import DataFrame as SparkDF  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402, N812
from pyspark.sql.types import (  # noqa: E402
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    TimestampNTZType,
    TimestampType,
)

CATALOG, SCHEMA = W["catalog"], W["schema"]
WRITE_DELTA = W["write_delta"] == "yes" and ON_DATABRICKS
if WRITE_DELTA:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA} "
              "COMMENT 'Shipping chokepoint transits, from ShippingDataPipeline'")

TABLES: set[str] = set()


def N(name: str) -> str:
    """Full name of a notebook table: catalog.schema.name for Delta, else the session view name."""
    return f"{CATALOG}.{SCHEMA}.{name}" if WRITE_DELTA else name


def sql(q: str) -> SparkDF:
    """Spark SQL with {table} placeholders filled in from the tables this notebook created."""
    return spark.sql(q.format(**{t: N(t) for t in TABLES}))


def land(sdf: SparkDF, name: str, comment: str, cluster_by: list[str] | None = None) -> SparkDF:
    """Write a Spark DataFrame as a Delta table (with comment and liquid clustering) or a session view."""
    TABLES.add(name)
    if WRITE_DELTA:
        w = sdf.write.mode("overwrite").option("overwriteSchema", "true")
        alter_cluster = False
        if cluster_by:
            try:
                w = w.clusterBy(*cluster_by)
            except AttributeError:  # DataFrameWriter.clusterBy is missing on older Serverless clients
                alter_cluster = True
        w.saveAsTable(N(name))
        if alter_cluster:
            spark.sql(f"ALTER TABLE {N(name)} CLUSTER BY ({', '.join(cluster_by)})")
        spark.sql(f"COMMENT ON TABLE {N(name)} IS '{comment.replace(chr(39), chr(39) * 2)}'")
    elif ON_DATABRICKS:
        sdf.createOrReplaceTempView(name)
    else:
        sdf.cache().createOrReplaceTempView(name)  # local Spark only; serverless has no DataFrame cache
    return spark.table(N(name))


# ---- chart theme: the same palette as the other pipeline notebooks ----
PALETTE = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948"]
SEQ = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]
SEQ_SCALE = [[i / (len(SEQ) - 1), c] for i, c in enumerate(SEQ)]
NEG, NEUTRAL, POS = "#e34948", "#a8a69e", "#2a78d6"
INK, INK2, MUTED, GRID, AXIS, SURFACE = "#0b0b0b", "#52514e", "#898781", "#e1e0d9", "#c3c2b7", "#fcfcfb"


_axis = dict(gridcolor=GRID, linecolor=AXIS, zerolinecolor=AXIS, tickfont=dict(color=MUTED),
             title=dict(font=dict(color=INK2)))
pio.templates["pipelines"] = go.layout.Template(layout=dict(
    font=dict(family="system-ui, -apple-system, Segoe UI, sans-serif", color=INK, size=13),
    paper_bgcolor=SURFACE, plot_bgcolor=SURFACE, colorway=PALETTE, xaxis=_axis, yaxis=_axis,
    hovermode="closest", title=dict(font=dict(size=17), x=0, xanchor="left"),
    legend=dict(orientation="v", x=1.02, xanchor="left", y=1, yanchor="top", title=None),
    margin=dict(l=60, r=30, t=80, b=50), hoverlabel=dict(bgcolor="white", font=dict(color=INK))))
pio.templates.default = "pipelines"


def show(fig, height=480, subtitle=None):
    if subtitle:
        t = fig.layout.title.text or ""
        fig.update_layout(title=dict(text=f"{t}<br><span style='font-size:12px;color:{INK2}'>{subtitle}</span>"),
                          margin=dict(t=105 + 30 * subtitle.count("<br>")))
    fig.update_layout(height=height, legend_title_text="")
    fig.update_xaxes(automargin=True)
    fig.update_yaxes(automargin=True)
    fig.show()


def html(s: str):
    if ON_DATABRICKS:
        displayHTML(s)  # noqa: F821
    else:
        from IPython.display import HTML
        from IPython.display import display as _d
        _d(HTML(s))


def table(df, n=50):
    if isinstance(df, SparkDF):
        df = df.limit(n).toPandas()
    if ON_DATABRICKS:
        display(df.head(n))  # noqa: F821
    else:
        print(df.head(n).to_string())


def tiles(items):
    """Row of stat tiles: [(label, value, note), ...]."""
    cells = "".join(
        f"<div style='flex:1;min-width:150px;padding:14px 16px;border:1px solid rgba(11,11,11,.10);"
        f"border-radius:10px;background:{SURFACE}'><div style='font-size:12px;color:{INK2}'>{label}</div>"
        f"<div style='font-size:28px;font-weight:600;color:{INK};margin-top:2px'>{value}</div>"
        f"<div style='font-size:12px;color:{MUTED};margin-top:2px'>{note}</div></div>"
        for label, value, note in items)
    html(f"<div style='display:flex;flex-wrap:wrap;gap:12px;font-family:system-ui,sans-serif'>{cells}</div>")


def num(v, spec: str = ".1f") -> str:
    """A number for printed text, or 'n/a' when it is missing (None or NaN)."""
    return "n/a" if v is None or pd.isna(v) else format(v, spec)


# ---- Tufte sparkline tables: word-sized lines inside a table, numbers beside them ----
GLANCE_CSS = (
    "<style>.gl{font-family:system-ui,-apple-system,'Segoe UI',sans-serif;font-size:13px;color:" + INK + ";"
    "border-collapse:collapse;font-variant-numeric:tabular-nums;margin:4px 0 12px}"
    ".gl th{font-weight:600;color:" + INK2 + ";text-align:right;padding:4px 0 4px 18px;"
    "border-bottom:1px solid " + AXIS + "}"
    ".gl td{text-align:right;padding:3px 0 3px 18px;vertical-align:middle}"
    ".gl th:first-child,.gl td:first-child{text-align:left;padding-left:0}"
    ".gl td.sp{padding-left:14px}.gl .mut{color:" + MUTED + "}"
    ".gl tr.grp td{padding-top:10px;font-weight:600;color:" + INK2 + ";text-align:left}"
    ".glcap{font-family:system-ui,sans-serif;font-size:12px;color:" + INK2 + ";margin:0 0 4px}</style>")


def spark_svg(values, w=130, h=22, color=MUTED, accent=None):
    """A sparkline: the series as a thin line, the middle half of its values as a faint band (the
    'normal range'), and the latest value as a dot. No axes: the table cells beside it carry the numbers."""
    v = np.asarray(values, dtype=float)
    v = v[np.isfinite(v)]
    if len(v) < 2:
        return ""
    lo, hi = float(v.min()), float(v.max())
    span = (hi - lo) or 1.0

    def y(val):
        return h - 2.5 - (val - lo) / span * (h - 5)

    xs = np.linspace(1.5, w - 3.5, len(v))
    q1, q3 = np.percentile(v, [25, 75])
    pts = " ".join(f"{a:.1f},{y(b):.1f}" for a, b in zip(xs, v))
    return (f'<svg width="{w}" height="{h}" viewBox="0 0 {w} {h}" style="vertical-align:middle">'
            f'<rect x="0" y="{y(q3):.1f}" width="{w}" height="{max(y(q1) - y(q3), 0.5):.1f}" '
            f'fill="{GRID}" opacity="0.7"/>'
            f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="1.2" stroke-linejoin="round"/>'
            f'<circle cx="{xs[-1]:.1f}" cy="{y(v[-1]):.1f}" r="2.3" fill="{accent or PALETTE[0]}"/></svg>')


def glance(headers, rows, caption=None):
    """Render a sparkline table. rows: lists of cell HTML; a row given as a plain string is a group label."""
    body = "".join(f'<tr class="grp"><td colspan="{len(headers)}">{r}</td></tr>' if isinstance(r, str)
                   else "<tr>" + "".join(f'<td class="sp">{c}</td>' if str(c).startswith("<svg") else f"<td>{c}</td>"
                                         for c in r) + "</tr>" for r in rows)
    cap = f'<div class="glcap">{caption}</div>' if caption else ""
    html(GLANCE_CSS + cap + '<table class="gl"><tr>' + "".join(f"<th>{x}</th>" for x in headers) + "</tr>"
         + body + "</table>")


def pct_cell(x, digits=0):
    """A signed percent change in text ink: the sign carries direction, so color is not needed."""
    return "&ndash;" if x is None or not np.isfinite(x) else f"{x:+.{digits}%}"


# ---- the repo's reference module and its Spark SQL rebuild ----
NOTEBOOK_DIR = os.getcwd()
REPO_ROOT = os.path.abspath(os.path.join(NOTEBOOK_DIR, "..", ".."))
for p in (REPO_ROOT, NOTEBOOK_DIR):
    if p not in sys.path:
        sys.path.insert(0, p)
from flag_eval import (  # noqa: E402
    event_windows,
    false_flag_rate,
    first_flags,
    lower_band,
    outside_windows,
)
from route_shift_spark import (  # noqa: E402
    assert_frames_match,
    measure_sql,
    transfers_sql,
    weekly_transits_sql,
)

from src.ml.route_shift.episodes import (  # noqa: E402
    AFTER_WEEKS,
    EPISODES,
    GAP_WEEKS,
    LATEST_WEEKS,
    PRE_WEEKS,
    SETTLED,
    SHIP_TYPES,
    SIGNIFICANT,
    YEAR,
    measure,
    transfers,
    weekly_transits,
)

# ---- the dataset, pinned to one commit ----
REPO = "ZanderL1337/shipping-data-pipeline"
SOURCES = ["chokepoint_transits", "chokepoint_profiles", "port_weekly", "port_profiles"]
_info = HfApi().dataset_info(REPO, revision=W["hf_revision"], files_metadata=True)
HF_SHA = _info.sha
FILES = {t: sorted((s.rfilename, s.size) for s in _info.siblings
                   if s.rfilename.startswith(f"{t}/") and s.rfilename.endswith(".parquet"))
         for t in SOURCES}
for t, files in FILES.items():
    assert files, f"no parquet files for {t} at {HF_SHA}"
LOCAL = {t: [hf_hub_download(REPO, f, repo_type="dataset", revision=HF_SHA) for f, _ in files]
         for t, files in FILES.items()}

# ---- the landing area: a Unity Catalog volume on Databricks, a scratch folder locally ----
if WRITE_DELTA:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing "
              "COMMENT 'Raw files from Hugging Face and the streaming replay'")
    LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
elif not ON_DATABRICKS:
    LANDING = tempfile.mkdtemp(prefix="shipping_landing_")
else:
    LANDING = None

print(f"spark {spark.version} | Delta writes: {WRITE_DELTA} | target: {CATALOG}.{SCHEMA}")
print(f"dataset {REPO} | revision '{W['hf_revision']}' -> commit {HF_SHA}")
for t, files in FILES.items():
    for f, size in files:
        print(f"  {f}  {size / 1e6:.1f} MB")
print(f"landing area: {LANDING}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Bronze: land the source tables as-is
# MAGIC Bronze keeps the source rows and adds three lineage columns: which file a row came from, which
# MAGIC dataset commit, and when it was loaded. The one change is the timestamp type: `ingested_at` is
# MAGIC stored without a time zone in the Parquet file and is read as a UTC `TIMESTAMP`.
# MAGIC
# MAGIC How the files reach Spark depends on where the notebook runs. With Delta writes on, each file is
# MAGIC copied into the `landing` volume and Spark reads it there. Locally Spark reads the downloaded file.
# MAGIC Only on Databricks with Delta writes off does pandas hand the rows to Spark, and then just the
# MAGIC columns and rows later sections use (`port_weekly` has about 850,000 rows, too many to push through
# MAGIC one Spark Connect message).

# COMMAND ----------

LOADED_AT = datetime.now(timezone.utc).isoformat(timespec="seconds")  # noqa: UP017  (Serverless env 1 is Python 3.10)
# Databricks with Delta writes off: what later sections need from each table (columns, row filter).
PANDAS_KEEP: dict[str, tuple[list[str] | None, list[tuple] | None]] = {
    "chokepoint_transits": (None, None),
    "chokepoint_profiles": (None, None),
    "port_weekly": (["week_start", "port_id", "port_name", "country", "iso3", "is_complete_week",
                     "portcalls", "portcalls_tanker"], [("week_start", ">=", date(2025, 1, 1))]),
    "port_profiles": (["port_id", "port_name", "country", "iso3", "latitude", "longitude"], None),
}


def read_source(src: str) -> SparkDF:
    """One HF table as a Spark DataFrame with lineage columns, read by the route this run allows."""
    parts = []
    for (rfile, _), local in zip(FILES[src], LOCAL[src], strict=True):
        if WRITE_DELTA:
            path = f"{LANDING}/raw/{rfile}"
            os.makedirs(os.path.dirname(path), exist_ok=True)
            shutil.copyfile(local, path)
            sdf = spark.read.parquet(path)
        elif not ON_DATABRICKS:
            sdf = spark.read.parquet(local)
        else:
            cols, filters = PANDAS_KEEP[src]
            sdf = spark.createDataFrame(pd.read_parquet(local, columns=cols, filters=filters))
        parts.append(sdf.withColumn("_source_file", F.lit(rfile)))
    sdf = reduce(lambda a, b: a.unionByName(b), parts)
    for f in sdf.schema.fields:
        if isinstance(f.dataType, TimestampNTZType):
            sdf = sdf.withColumn(f.name, F.col(f.name).cast("timestamp"))
    return sdf.withColumn("_hf_revision", F.lit(HF_SHA)).withColumn("_loaded_at", F.lit(LOADED_AT))


READ_ROUTE = ("copied to the landing volume, spark.read.parquet" if WRITE_DELTA
              else "local file, spark.read.parquet" if not ON_DATABRICKS
              else "pandas -> createDataFrame (trimmed columns and rows)")
BRONZE = {
    "bronze_transits": ("chokepoint_transits", "IMF PortWatch daily transits per chokepoint and ship type, raw copy"),
    "bronze_profiles": ("chokepoint_profiles", "IMF PortWatch chokepoint names, coordinates and vessel mix, raw copy"),
    "bronze_port_weekly": ("port_weekly", "IMF PortWatch port calls per port and week, raw copy"),
    "bronze_port_profiles": ("port_profiles", "IMF PortWatch port names, countries and coordinates, raw copy"),
}
t0 = time.time()
for name, (src, comment) in BRONZE.items():
    land(read_source(src), name, comment)
print(f"bronze read route: {READ_ROUTE}")
print(f"bronze landed in {time.time() - t0:.1f}s")
BRONZE_ROWS = {r["table_name"]: r["n_rows"] for r in sql("""
    SELECT 'bronze_transits' AS table_name, COUNT(*) AS n_rows FROM {bronze_transits}
    UNION ALL SELECT 'bronze_profiles', COUNT(*) FROM {bronze_profiles}
    UNION ALL SELECT 'bronze_port_weekly', COUNT(*) FROM {bronze_port_weekly}
    UNION ALL SELECT 'bronze_port_profiles', COUNT(*) FROM {bronze_port_profiles}
""").collect()}
for t, n in BRONZE_ROWS.items():
    print(f"  {t}: {n:,} rows")
assert not {"year", "month"} & {c for t in BRONZE for c in spark.table(N(t)).columns}, \
    "a source table carries a year or month column"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Silver: one row per chokepoint and day
# MAGIC - Only IMF PortWatch rows (`source = 'imf_portwatch'`), as the repo's `load_daily` reads them.
# MAGIC - A re-fetch can store the same chokepoint-day twice. Silver keeps the most recently ingested copy
# MAGIC   (`ROW_NUMBER` over `ingested_at`, since open-source Spark has no `QUALIFY`) and prints how many
# MAGIC   rows that removed.
# MAGIC - The pipeline's `partition_date` (when the file was written) and the lineage columns are dropped.
# MAGIC - The Delta table gets `CHECK (n_total >= 0)`, so a bad write is rejected instead of charted.
# MAGIC
# MAGIC Data-quality gates, checked as `assert`s: all 28 chokepoints are present, no transit counts are
# MAGIC negative, and no chokepoint-day appears twice.

# COMMAND ----------

N_COLS = [f"n_{t}" for t in ["container", "dry_bulk", "general_cargo", "roro", "tanker", "cargo", "total"]]
assert {f"n_{t}" for t in SHIP_TYPES} <= set(N_COLS)
CAP_COLS = [c for c in spark.table(N("bronze_transits")).columns if c.startswith("capacity")]
SILVER_COLS = ["transit_date", "chokepoint_id", "chokepoint_name", *N_COLS, *CAP_COLS, "ingested_at"]

silver = sql(f"""
    SELECT {', '.join(SILVER_COLS)}
    FROM (
        SELECT *, ROW_NUMBER() OVER (
            PARTITION BY chokepoint_name, transit_date ORDER BY ingested_at DESC) AS copy
        FROM {{bronze_transits}}
        WHERE source = 'imf_portwatch'
    )
    WHERE copy = 1
""")
silver = land(silver, "silver_transits",
              "IMF PortWatch daily transits, one row per chokepoint and day (latest ingest kept)",
              cluster_by=["chokepoint_name"])
if WRITE_DELTA:
    spark.sql(f"ALTER TABLE {N('silver_transits')} DROP CONSTRAINT IF EXISTS n_total_nonnegative")
    spark.sql(f"ALTER TABLE {N('silver_transits')} ADD CONSTRAINT n_total_nonnegative CHECK (n_total >= 0)")

q = sql("""
    SELECT (SELECT COUNT(*) FROM {bronze_transits} WHERE source = 'imf_portwatch') AS n_portwatch,
           COUNT(*) AS n_rows,
           COUNT(DISTINCT chokepoint_name, transit_date) AS n_keys,
           COUNT(DISTINCT chokepoint_name) AS n_chokepoints,
           SUM(CASE WHEN n_total < 0 THEN 1 ELSE 0 END) AS n_negative,
           MIN(transit_date) AS first_day, MAX(transit_date) AS last_day
    FROM {silver_transits}
""").first()
SILVER_ROWS = q["n_rows"]
print(f"silver_transits: {q['n_portwatch']:,} PortWatch rows in, {SILVER_ROWS:,} out, "
      f"{q['n_portwatch'] - SILVER_ROWS:,} duplicates removed")
print(f"  {q['n_chokepoints']} chokepoints, {q['first_day']} to {q['last_day']}")
assert q["n_chokepoints"] == 28, f"expected 28 chokepoints, got {q['n_chokepoints']}"
assert q["n_keys"] == SILVER_ROWS, "duplicate (chokepoint, transit_date) in silver"
assert q["n_negative"] == 0, "negative n_total in silver"
assert not {"year", "month", "partition_date"} & set(silver.columns)
print("gates passed: 28 chokepoints, no duplicate chokepoint-days, no negative counts")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gold: weekly transits per chokepoint and ship type
# MAGIC Mean daily transits per Monday-to-Sunday week, for each chokepoint and ship type. Weeks with fewer
# MAGIC than 7 days of data are dropped. This is `episodes.weekly_transits` from the repo, rebuilt as Spark
# MAGIC SQL in `route_shift_spark.weekly_transits_sql`; every later section reads this table. It is
# MAGIC clustered by chokepoint, since every query filters on one.
# MAGIC
# MAGIC Gate: every `week_start` is a Monday.

# COMMAND ----------

gold = land(weekly_transits_sql(spark, N("silver_transits")), "gold_weekly_transits",
            "Mean daily transits per chokepoint, ship type and Monday-to-Sunday week (full weeks only)",
            cluster_by=["chokepoint"])
q = sql("""
    SELECT COUNT(*) AS n_rows, COUNT(DISTINCT chokepoint) AS n_chokepoints,
           COUNT(DISTINCT ship_type) AS n_types, COUNT(DISTINCT week_start) AS n_weeks,
           SUM(CASE WHEN dayofweek(week_start) <> 2 THEN 1 ELSE 0 END) AS n_not_monday,
           MIN(week_start) AS first_week, MAX(week_start) AS last_week
    FROM {gold_weekly_transits}
""").first()
GOLD_ROWS = q["n_rows"]
print(f"gold_weekly_transits: {GOLD_ROWS:,} rows | {q['n_chokepoints']} chokepoints x {q['n_types']} ship types "
      f"x up to {q['n_weeks']} weeks ({q['first_week']} to {q['last_week']})")
assert q["n_not_monday"] == 0, f"{q['n_not_monday']} gold rows have a week_start that is not a Monday"
assert q["n_chokepoints"] == 28 and q["n_types"] == len(SHIP_TYPES)
print("gate passed: every week_start is a Monday")

tiles([
    ("bronze_transits", f"{BRONZE_ROWS['bronze_transits']:,}", "raw daily rows"),
    ("silver_transits", f"{SILVER_ROWS:,}", "one per chokepoint and day"),
    ("gold_weekly_transits", f"{GOLD_ROWS:,}", "chokepoint x ship type x week"),
    ("bronze_port_weekly", f"{BRONZE_ROWS['bronze_port_weekly']:,}", "port calls, for the Hormuz lens"),
])

SHOWN = ["Suez Canal", "Cape of Good Hope", "Bab el-Mandeb Strait", "Panama Canal"]
pdf = sql("""
    SELECT week_start, chokepoint, transits FROM {gold_weekly_transits}
    WHERE ship_type = 'total' AND chokepoint IN ('Suez Canal', 'Cape of Good Hope',
                                                 'Bab el-Mandeb Strait', 'Panama Canal')
    ORDER BY week_start
""").toPandas()
fig = go.Figure()
for cp in SHOWN:
    d = pdf[pdf["chokepoint"] == cp]
    fig.add_trace(go.Scatter(x=d["week_start"], y=d["transits"], mode="lines", name=cp, line=dict(width=1.6)))
fig.update_layout(title="Ships per day through four chokepoints, weekly mean",
                  yaxis_title="ships per day (all types)")
show(fig, subtitle="From gold_weekly_transits. Sections 5 and 6 measure the changes; this chart only shows "
                   "the weekly series.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### All 28 chokepoints at a glance
# MAGIC One row per chokepoint: the weekly series as a sparkline (the faint band is the middle half of its weeks,
# MAGIC the dot is the latest week), then the numbers. Rows are sorted by the change against the 2023 average,
# MAGIC the last full year before the Red Sea attacks, so the rerouting reads from the top and bottom of the table.

# COMMAND ----------

wk = sql("""
    SELECT week_start, chokepoint, transits FROM {gold_weekly_transits} WHERE ship_type = 'total'
""").toPandas()
wk["week_start"] = pd.to_datetime(wk["week_start"])
wide = wk.pivot_table(index="week_start", columns="chokepoint", values="transits").sort_index()
base23 = wide[wide.index.year == 2023].mean()
recent = wide.tail(4).mean()
glance_rows = []
for cp in (recent / base23 - 1).sort_values().index:
    s_ = wide[cp].dropna()
    glance_rows.append([cp, spark_svg(s_.values), f"{base23[cp]:,.1f}", f"{recent[cp]:,.1f}",
                        pct_cell(recent[cp] / base23[cp] - 1), f"{s_.min():,.0f}&ndash;{s_.max():,.0f}"])
glance(["Chokepoint", f"Weekly, {wide.index[0]:%Y}&ndash;{wide.index[-1]:%Y}", "2023 avg", "Last 4 wk", "Change",
        "Weekly range"], glance_rows,
       caption=f"Ships per day, all types, weekly mean. Latest week starts {wide.index[-1]:%Y-%m-%d}.")

# COMMAND ----------

# Small multiples: every chokepoint on the same axes, indexed to its own 2023 average, so a 60% drop at a
# small strait and at a large canal look the same size. Sorted as in the table above. Chokepoints that
# averaged under 5 ships a day in 2023 are left out: an index on so small a base is mostly noise.
MIN_BASE = 5
ORDERED = [cp for cp in (recent / base23 - 1).sort_values().index if base23[cp] >= MIN_BASE]
SMALL = sorted(set(base23.index) - set(ORDERED))
idx23 = (wide / base23 * 100).clip(upper=250)
n_cols = 7
n_rows = -(-len(ORDERED) // n_cols)
fig = make_subplots(rows=n_rows, cols=n_cols, shared_xaxes=True, shared_yaxes=True, vertical_spacing=0.07,
                    horizontal_spacing=0.015, subplot_titles=ORDERED)
for i, cp in enumerate(ORDERED):
    r, c = divmod(i, n_cols)
    s_ = idx23[cp].dropna()
    fig.add_trace(go.Scatter(x=s_.index, y=s_.values, mode="lines", line=dict(width=1.2, color=PALETTE[0]),
                             showlegend=False, hovertemplate="%{x|%Y-%m-%d}: %{y:.0f}<extra>" + cp + "</extra>"),
                  row=r + 1, col=c + 1)
    fig.add_hline(y=100, line=dict(color=AXIS, width=1), row=r + 1, col=c + 1)
fig.update_annotations(font=dict(size=11, color=INK2))
fig.update_yaxes(range=[0, 250], tickvals=[0, 100, 200], showgrid=False)
fig.update_xaxes(nticks=3, tickformat="%Y", showgrid=False)
fig.update_layout(title="Every chokepoint against its own 2023 average (= 100), weekly")
show(fig, height=640, subtitle="Same scale in every panel; values above 250 are cut off at the top. Sorted from the "
                               f"largest fall (top left) to the largest rise. Left out (under {MIN_BASE} ships a day "
                               f"in 2023): {', '.join(SMALL)}.")

# COMMAND ----------

# Slope chart: which ship types left Suez and which turned up at the Cape. One line per ship type from the
# 2023 average to the last 26 weeks, labelled at both ends instead of through a legend.
mix = sql("""
    SELECT chokepoint, ship_type, week_start, transits FROM {gold_weekly_transits}
    WHERE chokepoint IN ('Suez Canal', 'Cape of Good Hope') AND ship_type <> 'total'
""").toPandas()
mix["week_start"] = pd.to_datetime(mix["week_start"])
last26 = mix["week_start"].max() - pd.Timedelta(weeks=25)
before = mix[mix["week_start"].dt.year == 2023].groupby(["chokepoint", "ship_type"])["transits"].mean()
after = mix[mix["week_start"] >= last26].groupby(["chokepoint", "ship_type"])["transits"].mean()
types = sorted(mix["ship_type"].unique(), key=lambda t: -before.get(("Suez Canal", t), 0))


def spread(vals, gap):
    """Label positions: the values, nudged apart so no two labels sit closer than `gap`."""
    order_ = np.argsort(vals)
    pos = np.asarray(vals, dtype=float)[order_].copy()
    for k in range(1, len(pos)):
        pos[k] = max(pos[k], pos[k - 1] + gap)
    out = np.empty_like(pos)
    out[order_] = pos
    return out


fig = make_subplots(rows=1, cols=2, shared_yaxes=True, horizontal_spacing=0.22,
                    subplot_titles=["Suez Canal", "Cape of Good Hope"])
top = max(before.max(), after.max())
for j, cp in enumerate(["Suez Canal", "Cape of Good Hope"], 1):
    ends = {x: np.array([(before if x == 0 else after).get((cp, t), 0.0) for t in types]) for x in (0, 1)}
    label_y = {x: spread(v, top * 0.045) for x, v in ends.items()}
    for i, t in enumerate(types):
        name = t.replace("_", " ")
        a, b = ends[0][i], ends[1][i]
        fig.add_trace(go.Scatter(x=[0, 1], y=[a, b], mode="lines+markers", showlegend=False,
                                 line=dict(width=2, color=PALETTE[i % len(PALETTE)]), marker=dict(size=8),
                                 hovertemplate=f"{name}: %{{y:.1f}} ships/day<extra>{cp}</extra>"), row=1, col=j)
        for x, val, anchor in [(0, a, "right"), (1, b, "left")]:
            fig.add_annotation(x=x, y=label_y[x][i], text=(f"{name} {val:.0f}" if x == 0 else f"{val:.0f} {name}"),
                               showarrow=False, xanchor=anchor, xshift=-8 if x == 0 else 8,
                               font=dict(size=11, color=INK2), row=1, col=j)
fig.update_xaxes(tickvals=[0, 1], ticktext=["2023 average", "last 26 weeks"], range=[-0.55, 1.55], showgrid=False)
fig.update_yaxes(rangemode="tozero", showgrid=False)
fig.update_yaxes(title="ships per day", row=1, col=1)
fig.update_layout(title="Which ships left Suez, and which went round the Cape")
show(fig, height=460, subtitle=f"Mean ships per day by type. Last 26 weeks: from {last26:%Y-%m-%d}. Labels sit at "
                               "both ends of each line, so no legend is needed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Streaming ingest: a replay of daily files
# MAGIC In production the pipeline writes a new batch of daily rows every day. This section **replays** the
# MAGIC pinned snapshot that way, to show the ingest pattern, not new data:
# MAGIC
# MAGIC 1. Silver's daily rows are split into three arrival batches: the history up to 14 days before the
# MAGIC    newest date, then two 7-day batches.
# MAGIC 2. Each batch lands as one Parquet file in the landing volume (`landing/transits/`).
# MAGIC 3. After each file arrives, `readStream` (with silver's schema given explicitly, so nothing is
# MAGIC    inferred from the first file) feeds `writeStream` with `trigger(availableNow=True)`: the query
# MAGIC    processes every file not yet seen, then stops. The checkpoint in the same volume records which
# MAGIC    files were processed.
# MAGIC 4. One more trigger with no new file must ingest 0 rows, and the streamed table must hold exactly
# MAGIC    silver's rows (same count, same chokepoint-day keys).
# MAGIC
# MAGIC The stream writes a Delta table on Databricks; locally it writes a Parquet folder that is read back
# MAGIC as a view. With Delta writes off on Databricks there is no volume, so the section is skipped. It
# MAGIC is also skipped on a local Windows run without Hadoop's native libraries (`HADOOP_HOME`), which
# MAGIC Spark needs there to list a local folder.

# COMMAND ----------

if LANDING is None:
    print("streaming replay skipped: Delta writes are off, so there is no landing volume to stream from")
elif not ON_DATABRICKS and os.name == "nt" and not os.environ.get("HADOOP_HOME"):
    print("streaming replay skipped: local Spark on Windows needs Hadoop's native libraries "
          "(HADOOP_HOME) to list a folder; run it on Databricks or Linux")
else:
    STREAM_SRC = f"{LANDING}/transits"
    CHECKPOINT = f"{LANDING}/_checkpoints/bronze_transits_stream"
    SINK = None if WRITE_DELTA else os.path.join(LANDING, "bronze_transits_stream")
    for path in (STREAM_SRC, CHECKPOINT, SINK):  # a rerun replays from scratch
        if path and os.path.exists(path):
            shutil.rmtree(path)
    os.makedirs(STREAM_SRC, exist_ok=True)
    if WRITE_DELTA:
        spark.sql(f"DROP TABLE IF EXISTS {N('bronze_transits_stream')}")
    TABLES.add("bronze_transits_stream")
    STREAM_SCHEMA = spark.table(N("silver_transits")).schema

    last_day = sql("SELECT MAX(transit_date) AS d FROM {silver_transits}").first()["d"]
    cut1, cut2 = last_day - timedelta(days=14), last_day - timedelta(days=7)
    BATCHES = [
        ("batch_1_history", f"transit_date <= DATE'{cut1}'"),
        ("batch_2_week", f"transit_date > DATE'{cut1}' AND transit_date <= DATE'{cut2}'"),
        ("batch_3_week", f"transit_date > DATE'{cut2}'"),
    ]

    def stream_rows() -> int:
        """Rows in the streamed table so far (0 before the first trigger creates it)."""
        if WRITE_DELTA:
            return spark.table(N("bronze_transits_stream")).count() if spark.catalog.tableExists(
                N("bronze_transits_stream")) else 0
        if not os.path.isdir(os.path.join(SINK, "_spark_metadata")):
            return 0
        spark.read.parquet(SINK).createOrReplaceTempView("bronze_transits_stream")
        return spark.table("bronze_transits_stream").count()

    def reported_rows(query) -> int | None:
        """Input rows the query's progress reports give, or None when a client reports them differently."""
        try:
            return sum(int(p["numInputRows"] if isinstance(p, dict) else p.numInputRows)
                       for p in query.recentProgress)
        except Exception as e:
            print(f"rows reported by the query unreadable here ({type(e).__name__}: {str(e)[:120]})")
            return None

    def trigger() -> tuple[int | None, int]:
        """Run the stream once over every unseen file; return (rows reported by the query, rows added)."""
        before = stream_rows()
        w = (spark.readStream.schema(STREAM_SCHEMA).parquet(STREAM_SRC)
             .withColumn("_streamed_at", F.current_timestamp())
             .writeStream.option("checkpointLocation", CHECKPOINT).trigger(availableNow=True))
        query = w.toTable(N("bronze_transits_stream")) if WRITE_DELTA else w.format("parquet").start(SINK)
        query.awaitTermination()
        return reported_rows(query), stream_rows() - before

    ARROW = {DateType: pa.date32(), IntegerType: pa.int32(), LongType: pa.int64(),
             DoubleType: pa.float64(), StringType: pa.string(), TimestampType: pa.timestamp("us", tz="UTC")}
    FILE_SCHEMA = pa.schema([(f.name, ARROW[type(f.dataType)]) for f in STREAM_SCHEMA.fields])

    TRIGGERS = []
    for name, where in BATCHES:
        pdf = sql(f"SELECT * FROM {{silver_transits}} WHERE {where}").toPandas()
        pdf["ingested_at"] = pd.to_datetime(pdf["ingested_at"]).dt.tz_localize("UTC")
        pq.write_table(pa.Table.from_pandas(pdf, schema=FILE_SCHEMA, preserve_index=False),
                       f"{STREAM_SRC}/{name}.parquet")
        reported, added = trigger()
        TRIGGERS.append((name, len(pdf), reported, added))
    reported, added = trigger()
    TRIGGERS.append(("no new file", 0, reported, added))

    if WRITE_DELTA:
        spark.sql(f"COMMENT ON TABLE {N('bronze_transits_stream')} IS "
                  "'Replay of silver_transits as three arriving daily files, ingested with Structured Streaming'")
    print(f"landing folder: {STREAM_SRC}")
    print(f"{'trigger':<18}{'file rows':>12}{'reported':>12}{'added':>12}")
    for name, n_file, reported, added in TRIGGERS:
        print(f"{name:<18}{n_file:>12,}{'n/a' if reported is None else format(reported, ','):>12}{added:>12,}")

    k = sql("""
        SELECT (SELECT COUNT(*) FROM {bronze_transits_stream}) AS n_stream,
               (SELECT COUNT(*) FROM (SELECT chokepoint_name, transit_date FROM {bronze_transits_stream}
                                      EXCEPT SELECT chokepoint_name, transit_date FROM {silver_transits})) AS only_stream,
               (SELECT COUNT(*) FROM (SELECT chokepoint_name, transit_date FROM {silver_transits}
                                      EXCEPT SELECT chokepoint_name, transit_date FROM {bronze_transits_stream})) AS only_silver
    """).first()
    print(f"bronze_transits_stream: {k['n_stream']:,} rows | silver_transits: {SILVER_ROWS:,} rows | "
          f"keys only in stream: {k['only_stream']} | keys only in silver: {k['only_silver']}")
    assert all(added == n_file for _, n_file, _, added in TRIGGERS), "a trigger did not ingest exactly its file"
    assert TRIGGERS[-1][3] == 0, "the trigger with no new file ingested rows"
    assert sum(added for *_, added in TRIGGERS) == SILVER_ROWS
    assert k["n_stream"] == SILVER_ROWS and k["only_stream"] == 0 and k["only_silver"] == 0, \
        "streamed table differs from silver_transits"
    print("gates passed: triggers sum to silver's rows, the empty trigger added 0, same keys as silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Route episodes: the rerouting measurement in Spark, matched to `route_shift`
# MAGIC The repo lists each route disruption once, in `route_shift.episodes.EPISODES`: the Monday of its
# MAGIC first affected week, the chokepoints where traffic fell first (the route) and where it could go
# MAGIC instead (the alternatives). The table below is read from that module, not retyped.
# MAGIC
# MAGIC For every episode, chokepoint and ship type the measurement asks: how many more or fewer ships a
# MAGIC day than before?
# MAGIC - **Before** is the mean of the baseline weeks, which end a little before the start, so ships that
# MAGIC   switched early do not count as "before".
# MAGIC - **Change** is the mean difference over the weeks after the start once the new level has settled.
# MAGIC   An episode that has not reached those weeks yet (a live one) uses its newest weeks instead.
# MAGIC - **Noise** comes from placebo starts: the same measurement repeated at every Monday when no episode
# MAGIC   at that chokepoint could have touched the weeks used. There the true change is zero, so the spread
# MAGIC   of these fake changes is the noise level. `z` = change / noise, and a change counts as real when
# MAGIC   `|z|` is at least `SIGNIFICANT`.
# MAGIC - **Method**: each chokepoint and ship type uses either the raw change or a seasonal one (minus the
# MAGIC   same weeks a year earlier), whichever is less noisy in the placebos. The choice never looks at the
# MAGIC   episode itself.
# MAGIC - **Transfer ratio**: the change at the alternatives per ship lost on the route's first chokepoint.
# MAGIC   1.0 means every ship that left Suez turned up at the Cape.
# MAGIC
# MAGIC The constants (baseline length, gap, settled weeks, threshold) are printed below from the module.

# COMMAND ----------

table(pd.DataFrame([{"episode": e.name, "label": e.label, "start": e.start, "route": ", ".join(e.route),
                     "alternatives": ", ".join(e.alternatives) or "(none)", "note": e.note}
                    for e in EPISODES]))
print(f"from episodes.py: baseline = {PRE_WEEKS} weeks ending {GAP_WEEKS} weeks before the start | "
      f"change = mean of weeks {SETTLED[0]}-{SETTLED[-1]} after the start (the newest {LATEST_WEEKS} "
      f"weeks while an episode is younger) | real when |z| >= {SIGNIFICANT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Spark first, then the Python module on the same rows
# MAGIC `route_shift_spark.measure_sql` builds the measurement as a chain of Spark SQL views over a week
# MAGIC index (window functions for the baseline and the smoothed path, joins for the placebo starts); its
# MAGIC result is saved as `gold_episode_shifts`, and `transfers_sql` turns that into `gold_transfers`.
# MAGIC
# MAGIC Then the reference runs: silver's rows go to polars and through the repo's own
# MAGIC `weekly_transits`, `measure` and `transfers`. `assert_frames_match` compares all three steps cell
# MAGIC by cell (the weekly table too, since everything rests on it): the same keys, every number within
# MAGIC 1e-9, every label and count equal. If one value differs, the notebook stops here.

# COMMAND ----------

t0 = time.time()
shifts = land(measure_sql(spark, N("gold_weekly_transits"), EPISODES), "gold_episode_shifts",
              "Change in mean daily transits per route episode, chokepoint and ship type, with placebo "
              "noise and z (Spark SQL rebuild of route_shift.episodes.measure)")
moves = land(transfers_sql(spark, N("gold_episode_shifts"), EPISODES), "gold_transfers",
             "Alternative-route gain per ship lost from the route, by episode and ship type, with noise "
             "(Spark SQL rebuild of route_shift.episodes.transfers)")
print(f"Spark: gold_episode_shifts {shifts.count()} rows, gold_transfers {moves.count()} rows "
      f"in {time.time() - t0:.1f}s")

t0 = time.time()
daily_pdf = sql(f"SELECT transit_date, chokepoint_name, {', '.join(f'n_{t}' for t in SHIP_TYPES)} "
                "FROM {silver_transits}").toPandas()
daily_ref = pl.from_pandas(daily_pdf)
if daily_ref.schema["transit_date"] != pl.Date:  # some Spark clients hand dates to pandas as datetimes
    daily_ref = daily_ref.with_columns(pl.col("transit_date").cast(pl.Date))
assert daily_ref.schema["transit_date"] == pl.Date
assert all(daily_ref.schema[f"n_{t}"].is_integer() for t in SHIP_TYPES), daily_ref.schema
weekly_ref = weekly_transits(daily_ref)
shifts_ref = measure(weekly_ref)
moves_ref = transfers(shifts_ref)
print(f"reference: route_shift.episodes on {daily_ref.height:,} silver rows in {time.time() - t0:.1f}s")

MATCH_TOL = 1e-9
for step, got, want, keys in [
    ("weekly transits", spark.table(N("gold_weekly_transits")), weekly_ref, ["week_start", "chokepoint", "ship_type"]),
    ("measure", shifts, shifts_ref, ["episode", "chokepoint", "ship_type"]),
    ("transfers", moves, moves_ref, ["episode", "ship_type"]),
]:
    rows, diff = assert_frames_match(got, want, keys, tol=MATCH_TOL)
    print(f"{step:<16} Spark matches route_shift: {rows:,} rows, max abs diff {diff:.1e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. The Red Sea: how many ships lost at Suez went round the Cape?
# MAGIC The tiles give the transfer ratio for the Red Sea episode by ship type: Cape of Good Hope ships
# MAGIC gained per Suez ship lost, with its noise level (from the placebo noise of both chokepoints). The
# MAGIC range is the ratio plus or minus `SIGNIFICANT` (2) noise levels, and a ratio closer to zero than
# MAGIC that is marked "not significant", the same rule as for every change. The closing section uses the
# MAGIC same rule. Every number comes from the matched tables above.

# COMMAND ----------

MAIN_TYPES = ["container", "tanker", "dry_bulk", "total"]
TYPE_LABEL = {"container": "container ships", "tanker": "tankers", "dry_bulk": "dry bulk", "total": "all ships"}
RED = next(e for e in EPISODES if e.name == "red_sea")
ROUTE0, ALT0 = RED.route[0], RED.alternatives[0]
ALTS = ", ".join(RED.alternatives)
red = {r["ship_type"]: r for r in sql("SELECT * FROM {gold_transfers} WHERE episode = 'red_sea'").collect()}


def no_ratio(r) -> str | None:
    """Why a transfer row has no ratio, or None when it has one."""
    if not pd.isna(r["ratio"]):
        return None
    if pd.isna(r["route_change"]):
        return f"{ROUTE0} change unknown, so no ratio"
    return f"{ROUTE0} change {r['route_change']:+.1f}/day is within noise, so no ratio"


def ratio_range(r) -> str:
    """Noise and the ratio +/- SIGNIFICANT noise levels; 'not significant' when |ratio| is less than that."""
    if pd.isna(r["ratio_noise"]):
        return "no noise level"
    reach = SIGNIFICANT * r["ratio_noise"]
    flag = "; not significant" if abs(r["ratio"]) < reach else ""
    return f"noise {r['ratio_noise']:.2f}, range {r['ratio'] - reach:.2f} to {r['ratio'] + reach:.2f}{flag}"


def ratio_text(r) -> str:
    """One transfer row as text: '0.95 (noise 0.20, range 0.55 to 1.35)', or why there is no ratio."""
    return no_ratio(r) or f"{r['ratio']:.2f} ({ratio_range(r)})"


def ratio_tile(r) -> tuple[str, str]:
    """Tile value and note for one transfer row."""
    if no_ratio(r):
        return "n/a", no_ratio(r)
    return (f"{r['ratio']:.2f}",
            f"{ratio_range(r)}<br>{ROUTE0} {r['route_change']:+.1f}/day, {ALTS} {r['alt_change']:+.1f}/day")


tiles([(f"{TYPE_LABEL[t]}: {ALTS} gain per {ROUTE0} ship lost", *ratio_tile(red[t])) for t in MAIN_TYPES])
print(f"Red Sea episode from {RED.start}: {ALTS} ships gained per {ROUTE0} ship lost")
for t in MAIN_TYPES:
    r = red[t]
    print(f"  {t:<10} {ROUTE0} {num(r['route_change'], '+7.1f')}/day | {ALTS} {num(r['alt_change'], '+7.1f')}/day | "
          f"ratio {ratio_text(r)}")

lo_w = RED.start - timedelta(weeks=GAP_WEEKS + PRE_WEEKS + 16)
hi_w = RED.start + timedelta(weeks=AFTER_WEEKS + 16)
pdf = sql(f"""
    SELECT week_start, chokepoint, transits FROM {{gold_weekly_transits}}
    WHERE ship_type = 'total' AND chokepoint IN ('{ROUTE0}', '{ALT0}')
      AND week_start BETWEEN DATE'{lo_w}' AND DATE'{hi_w}'
    ORDER BY week_start
""").toPandas()
fig = go.Figure()
for cp, color in [(ROUTE0, PALETTE[0]), (ALT0, PALETTE[1])]:
    d = pdf[pdf["chokepoint"] == cp]
    fig.add_trace(go.Scatter(x=d["week_start"], y=d["transits"], mode="lines+markers", name=cp,
                             line=dict(width=2, color=color), marker=dict(size=4)))
# The two windows the measurement uses: the baseline and the settled weeks.
for x0, x1, label in [
    (RED.start - timedelta(weeks=GAP_WEEKS + PRE_WEEKS), RED.start - timedelta(weeks=GAP_WEEKS + 1), "baseline"),
    (RED.start + timedelta(weeks=SETTLED[0]), RED.start + timedelta(weeks=SETTLED[-1]), "settled weeks"),
]:
    fig.add_vrect(x0=x0, x1=x1, fillcolor=NEUTRAL, opacity=0.18, line_width=0)
    fig.add_annotation(x=x0, y=1, yref="paper", text=label, showarrow=False, xanchor="left", yanchor="bottom",
                       font=dict(size=11, color=INK2))
fig.add_shape(type="line", x0=RED.start, x1=RED.start, y0=0, y1=1, yref="paper",
              line=dict(color=MUTED, dash="dot", width=1))
fig.add_annotation(x=RED.start, y=0.02, yref="paper", text=f" start {RED.start}", showarrow=False,
                   xanchor="left", font=dict(size=11, color=INK2))
fig.update_layout(title=f"{ROUTE0} vs {ALT0} around the Red Sea attacks",
                  yaxis_title="ships per day (all types), weekly mean")
tot = red["total"]
show(fig, subtitle=f"From gold_weekly_transits. Measured change, all ships: {ROUTE0} {tot['route_change']:+.1f}/day, "
                   f"{ALT0} {tot['alt_change']:+.1f}/day (gold_transfers).")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Every episode: change, noise and timing
# MAGIC One row per episode, chokepoint and ship type (container, tanker, dry bulk, all ships), from
# MAGIC `gold_episode_shifts`. `verdict` is "real" when `|z|` reaches the threshold, "not significant"
# MAGIC otherwise, "no noise level" when the placebos give no noise (so no `z`), and "change unknown" when
# MAGIC the module gives no change. `half_weeks` and `most_weeks` are
# MAGIC the weeks after the start at which the smoothed change first reached half and 90% of its final
# MAGIC size; they are only given for real changes.
# MAGIC
# MAGIC `bab_2026` and `suez_return` are still running and have seen fewer weeks than the others. Until a
# MAGIC row has seen the first settled week, the module averages its newest weeks; once it has, it averages
# MAGIC only the settled weeks and needs at least half of them known, so for a while a live episode has no
# MAGIC change at all. The lines below the table say where each one stands, row by row.

# COMMAND ----------

chg = sql(f"""
    SELECT episode, chokepoint, role, ship_type, weeks_seen, settled, before, change, noise, z, method,
           half_weeks, most_weeks
    FROM {{gold_episode_shifts}}
    WHERE ship_type IN ({', '.join(f"'{t}'" for t in MAIN_TYPES)})
""").toPandas()


def verdict(change, z) -> str:
    """'change unknown', 'no noise level' (z is NaN), 'real' (|z| >= SIGNIFICANT) or 'not significant'."""
    return ("change unknown" if pd.isna(change) else "no noise level" if pd.isna(z)
            else "real" if abs(z) >= SIGNIFICANT else "not significant")


chg["verdict"] = [verdict(c, z) for c, z in zip(chg["change"], chg["z"], strict=True)]
ORDER = {"episode": {e.name: k for k, e in enumerate(EPISODES)}, "role": {"route": 0, "alternative": 1},
         "ship_type": {t: k for k, t in enumerate(MAIN_TYPES)}}
chg = chg.sort_values(["episode", "role", "chokepoint", "ship_type"],
                      key=lambda c: c.map(ORDER[c.name]) if c.name in ORDER else c)
cols = ["episode", "chokepoint", "role", "ship_type", "weeks_seen", "before", "change", "noise", "z", "verdict",
        "method", "half_weeks", "most_weeks"]
table(chg[cols].round({"before": 1, "change": 1, "noise": 1, "z": 1})
      .astype({"half_weeks": "Int64", "most_weeks": "Int64"}), n=len(chg))
print(f"{len(chg)} rows: " + ", ".join(f"{n} {v}" for v, n in chg["verdict"].value_counts().items()))


def weeks_used(seen: int, settled: bool) -> str:
    """The weeks measure() averages for a row, and how many of them must be known (its rule, restated)."""
    if settled:
        reached = min(seen, SETTLED[-1] + 1) - SETTLED[0]
        return (f"settled weeks {SETTLED[0]}-{SETTLED[-1]}, {reached} of {len(SETTLED)} reached, "
                f"{max(1, len(SETTLED) // 2)} must be known")
    if seen == 0:
        return "no weeks seen yet, so no change"
    n = min(seen, LATEST_WEEKS)
    return f"not yet settled: the newest {n} weeks ({seen - n}-{seen - 1}), {max(1, n // 2)} must be known"


for name in ("bab_2026", "suez_return"):
    d = chg[chg["episode"] == name]
    groups = d.groupby(["weeks_seen", "settled"]).size()
    print(f"{name}: live | change known for {int(d['change'].notna().sum())} of {len(d)} rows | "
          f"real: {int((d['verdict'] == 'real').sum())}")
    for (seen, settled), n in groups.items():
        print(f"  {n} rows: weeks 0-{int(seen) - 1} seen (of {AFTER_WEEKS + 1}) | change from "
              f"{weeks_used(int(seen), bool(settled))}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Hormuz: a closure with no way around
# MAGIC Every ship into or out of the Gulf passes the Strait of Hormuz, so `EPISODES` gives the Hormuz
# MAGIC closure no alternative route and there is no transfer ratio. Its change at the strait comes from
# MAGIC the same matched measurement. Each ship type uses the method its placebos chose (the mix is printed
# MAGIC below). A seasonal change is net of the same weeks a year earlier, so it can be larger than the
# MAGIC level before. The plain mean over the settled weeks, from `gold_weekly_transits`, is shown next to
# MAGIC it. A change with no noise level (no usable placebo starts) has no `z` and is labelled that way.

# COMMAND ----------

HZ = next(e for e in EPISODES if e.name == "hormuz")
hz = sql(f"""
    SELECT s.ship_type, s.weeks_seen, s.before, s.change, s.noise, s.z, s.method, s.half_weeks, s.most_weeks,
           w.settled_level
    FROM {{gold_episode_shifts}} s
    LEFT JOIN (
        SELECT ship_type, AVG(transits) AS settled_level FROM {{gold_weekly_transits}}
        WHERE chokepoint = '{HZ.route[0]}'
          AND week_start BETWEEN DATE'{HZ.start + timedelta(weeks=SETTLED[0])}'
                             AND DATE'{HZ.start + timedelta(weeks=SETTLED[-1])}'
        GROUP BY ship_type
    ) w ON w.ship_type = s.ship_type
    WHERE s.episode = 'hormuz'
""").toPandas().set_index("ship_type").loc[list(SHIP_TYPES)]


def hz_note(r) -> str:
    return (f"noise {num(r['noise'])}, z {num(r['z'])}, {verdict(r['change'], r['z'])} ({r['method']})<br>"
            f"before {num(r['before'])}/day; weeks {SETTLED[0]}-{SETTLED[-1]} mean {num(r['settled_level'])}/day")


tiles([(f"Hormuz, {TYPE_LABEL[t]}: change in ships per day", num(hz.loc[t, "change"], "+.1f"), hz_note(hz.loc[t]))
       for t in MAIN_TYPES])
print(f"Hormuz closure from {HZ.start} (level settled by {HZ.end}): ships per day at {HZ.route[0]}")
for t, r in hz.iterrows():
    print(f"  {t:<14} before {num(r['before'], '6.1f')} | weeks {SETTLED[0]}-{SETTLED[-1]} mean "
          f"{num(r['settled_level'], '6.1f')} | change {num(r['change'], '+6.1f')} | noise {num(r['noise'], '5.1f')} | "
          f"z {num(r['z'], '+6.1f')} | {verdict(r['change'], r['z'])} | {r['method']}")
mix = hz["method"].value_counts()
print("method chosen by the placebos at Hormuz: " + ", ".join(
    f"{m} for {n} of {len(hz)} ship types ({', '.join(hz.index[hz['method'] == m])})" for m, n in mix.items()))

# COMMAND ----------

# MAGIC %md
# MAGIC ### The ports lens: Gulf ports inside and outside the strait
# MAGIC An independent check from a different table. If the strait closed, the expectation is that ports
# MAGIC inside the Gulf go quiet and ports outside it do not; the numbers below test that rather than assume
# MAGIC it. Weekly port calls from `bronze_port_weekly` (complete weeks only, from 2025-10-01), joined to
# MAGIC `bronze_port_profiles` for each port's longitude.
# MAGIC
# MAGIC To judge a change against normal swings, the table also gives each group's lowest and highest week
# MAGIC before the closure and the spread (standard deviation) of its week-to-week % change then. A group
# MAGIC "held up" if its mean calls per week during the closure stayed within or above that before range.
# MAGIC The design did not fix this rule; it was added at review, after a first run of this section had
# MAGIC been seen. A group with no weeks in a period gets no mean for it and is listed as "no data to
# MAGIC judge", not counted as held up.
# MAGIC
# MAGIC The inside / outside rules are copied from `notebooks/shipping_eda.ipynb`, section 5d, "Check 2:
# MAGIC ports inside vs. outside the strait" (code cell id `17d41612`): Qatar, Kuwait, Bahrain and Iraq
# MAGIC are inside; UAE ports west of 56 E and Saudi ports east of 45 E are inside; Oman and Saudi ports
# MAGIC west of 45 E (the Red Sea coast) are outside. That cell's text names the UAE east coast as outside
# MAGIC too, but its query leaves it out; it is added here as UAE ports east of 56.2 E. Mina Saqr (Ras al
# MAGIC Khaimah) lies inside the Gulf but just east of 56 E, so, as in the EDA query, it falls in neither
# MAGIC group. The ports in each group are printed below.

# COMMAND ----------

GULF_ISO3 = ["QAT", "KWT", "BHR", "IRQ", "ARE", "SAU", "OMN"]
gulf_ports = sql(f"""
    SELECT w.week_start, w.port_id, w.port_name, w.portcalls,
           CASE
               WHEN w.iso3 IN ('QAT', 'KWT', 'BHR', 'IRQ')       THEN 'inside: Qatar, Kuwait, Bahrain, Iraq'
               WHEN w.iso3 = 'ARE' AND p.longitude < 56          THEN 'inside: UAE Gulf coast'
               WHEN w.iso3 = 'SAU' AND p.longitude >= 45         THEN 'inside: Saudi Gulf coast'
               WHEN w.iso3 = 'OMN'                               THEN 'outside: Oman'
               WHEN w.iso3 = 'ARE' AND p.longitude >= 56.2       THEN 'outside: UAE east coast'
               WHEN w.iso3 = 'SAU' AND p.longitude < 45          THEN 'outside: Saudi Red Sea coast'
           END AS area
    FROM {{bronze_port_weekly}} AS w
    JOIN {{bronze_port_profiles}} AS p ON p.port_id = w.port_id
    WHERE w.is_complete_week
      AND w.week_start >= DATE'2025-10-01'
      AND w.iso3 IN ({', '.join(f"'{c}'" for c in GULF_ISO3)})
""")
gulf_ports.createOrReplaceTempView("gulf_port_weeks")
AREAS = ["inside: Qatar, Kuwait, Bahrain, Iraq", "inside: UAE Gulf coast", "inside: Saudi Gulf coast",
         "outside: Oman", "outside: UAE east coast", "outside: Saudi Red Sea coast"]

for r in spark.sql("""
    SELECT COALESCE(area, '(no group)') AS area, COUNT(DISTINCT port_id) AS n_ports,
           array_join(array_sort(collect_set(port_name)), ', ') AS ports
    FROM gulf_port_weeks GROUP BY area ORDER BY area
""").collect():
    print(f"{r['area']} ({r['n_ports']} ports): {r['ports']}")

weekly_area = spark.sql("""
    SELECT week_start, area, SUM(portcalls) AS calls
    FROM gulf_port_weeks WHERE area IS NOT NULL
    GROUP BY week_start, area ORDER BY week_start
""").toPandas()
# Calls per week in each period = total calls / weeks, as the EDA query does per calendar month.
PERIODS = {"before": f"week_start < DATE'{HZ.start}'",
           "closure": f"week_start >= DATE'{HZ.start}' AND week_start < DATE'{HZ.end}'",
           "after_end": f"week_start >= DATE'{HZ.end}'"}
periods = spark.sql(f"""
    SELECT area, {', '.join(f"try_divide(SUM(IF({w}, portcalls, 0)), COUNT(DISTINCT IF({w}, week_start, NULL))) AS {p}"
                            for p, w in PERIODS.items())}
    FROM gulf_port_weeks WHERE area IS NOT NULL
    GROUP BY area
""").toPandas().set_index("area").reindex(AREAS)
periods["closure_vs_before_pct"] = 100 * (periods["closure"] / periods["before"] - 1)
periods["after_vs_before_pct"] = 100 * (periods["after_end"] / periods["before"] - 1)
wk = weekly_area.assign(week_start=pd.to_datetime(weekly_area["week_start"])).sort_values("week_start")
bw = wk[wk["week_start"] < pd.Timestamp(HZ.start)].groupby("area")["calls"]
periods = periods.join(bw.agg(before_min="min", before_max="max"))
periods["before_weekly_change_sd_pct"] = bw.apply(lambda s: 100 * s.pct_change().std())
periods["closure_vs_before_range"] = [
    "n/a" if r[["closure", "before_min", "before_max"]].isna().any()
    else "below" if r["closure"] < r["before_min"] else "above" if r["closure"] > r["before_max"] else "within"
    for _, r in periods.iterrows()]
print(f"\nport calls per week | before: 2025-10-01 to {HZ.start - timedelta(days=1)} | closure: {HZ.start} to "
      f"{HZ.end - timedelta(days=1)} (episode start to end in EPISODES) | after_end: {HZ.end} to the week of "
      f"{weekly_area['week_start'].max()}")
table(periods.round(0).reset_index(), n=len(periods))
for side in ("inside", "outside"):
    p = periods.loc[[a for a in AREAS if a.startswith(side)]]
    below = [f"{a.split(': ', 1)[1]} ({r['closure_vs_before_pct']:+.0f}%)" for a, r in p.iterrows()
             if r["closure_vs_before_range"] == "below"]
    held = int(p["closure_vs_before_range"].isin(["within", "above"]).sum())
    unknown = [a.split(": ", 1)[1] for a, r in p.iterrows() if r["closure_vs_before_range"] == "n/a"]
    print(f"{side} groups: {held} of {len(p)} held up (closure mean within or above the before range); "
          f"below it: {', '.join(below) or 'none'}" + (f"; no data to judge: {', '.join(unknown)}" if unknown else ""))

fig = go.Figure()
for k, area in enumerate(AREAS):
    d = weekly_area[weekly_area["area"] == area]
    fig.add_trace(go.Scatter(x=d["week_start"], y=d["calls"], mode="lines", name=area,
                             line=dict(width=2, color=PALETTE[k], dash="solid" if area.startswith("inside") else "dash")))
for day, label in [(HZ.start, "Hormuz episode start"), (HZ.end, "episode end")]:
    fig.add_shape(type="line", x0=day, x1=day, y0=0, y1=1, yref="paper", line=dict(color=MUTED, dash="dot", width=1))
    fig.add_annotation(x=day, y=1, yref="paper", text=f" {label}", showarrow=False, xanchor="left",
                       yanchor="bottom", font=dict(size=11, color=INK2))
fig.update_layout(title="Gulf port calls per week, inside vs outside the Strait of Hormuz",
                  yaxis_title="port calls per week (complete weeks)")
inside = periods.loc[[a for a in AREAS if a.startswith("inside")], "closure_vs_before_pct"]
outside = periods.loc[[a for a in AREAS if a.startswith("outside")], "closure_vs_before_pct"]
show(fig, height=520, subtitle=(
    f"From bronze_port_weekly. During the closure, inside groups changed by {num(inside.min(), '+.0f')}% to "
    f"{num(inside.max(), '+.0f')}% against before; outside groups by {num(outside.min(), '+.0f')}% to "
    f"{num(outside.max(), '+.0f')}%."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. An early flag: could weekly transits have flagged a disruption?
# MAGIC The rerouting measurement looks back at known episodes. This section asks a forward question. A
# MAGIC model forecasts next week's traffic at each chokepoint, and a week is **flagged** when the actual
# MAGIC count falls well below the forecast. Did the flags fire in the episodes, and how late? How often
# MAGIC do they fire when nothing listed in `EPISODES` was going on?
# MAGIC
# MAGIC These rules were fixed in the design (the spec and plan) before any result was seen, except the two
# MAGIC under "Added after the plan", which say when they were set:
# MAGIC - **Target**: `log1p` of the week's mean daily transits for all ships (`ship_type = 'total'`), from
# MAGIC   `gold_weekly_transits`. One model for all 28 chokepoints.
# MAGIC - **Features**: the same value 1, 2, 3, 4 and 52 weeks earlier, the week of the year, and the
# MAGIC   chokepoint. The lags come from joining the table to itself on a week index, so a missing week
# MAGIC   stays missing instead of the week before it sliding into its place. A row needs its own value and
# MAGIC   last week's. A missing older lag is filled with last week's value, and an indicator column says
# MAGIC   so. The forecast for a week uses only the weeks before it.
# MAGIC - **Splits by time, never random**: fit on weeks before 2022-07-04; score the next year (2022-07-04
# MAGIC   to 2023-07-02) to set the band; refit on every week before 2023-07-03; test from 2023-07-03. The
# MAGIC   band never sees a test week.
# MAGIC - **Band and flags**: error = actual - forecast, on the log scale. The lower band is the 2.5%
# MAGIC   quantile of the band year's errors (one side of a 95% band). A test week is flagged when its
# MAGIC   error is below the band. Only drops are flagged.
# MAGIC - **Baseline**: seasonal naive, the same week a year earlier (lag 52). Model and baseline are
# MAGIC   compared on the same test weeks (those with a known lag 52), by MAE and RMSE on the log scale.
# MAGIC - **Added after the plan.** The design fixed neither of these:
# MAGIC   - *The wording rule*, set by the builder before the first run: the comparison follows MAE,
# MAGIC     "beats" when the model's is at least 5% lower, "loses to" when at least 5% higher, "is about
# MAGIC     the same as" in between.
# MAGIC   - *A harder bar*, added at review after the first results had been seen: the model also sees last
# MAGIC     week's value, which the planned baseline does not. So a second baseline, last week's value
# MAGIC     carried forward (lag 1, persistence), is reported after the planned one, on the same weeks and
# MAGIC     with the same wording rule.
# MAGIC - **Event windows**: each test episode's `affected()` range at each of its chokepoints (printed
# MAGIC   below). Test episodes: panama_drought, red_sea, hormuz, bab_2026, suez_return.
# MAGIC - **False-flag rate** = flagged chokepoint-weeks outside every window / all chokepoint-weeks
# MAGIC   outside the windows, over all 28 chokepoints in the test period. Every flag outside a window is
# MAGIC   listed, because some may be real events that `EPISODES` does not list.

# COMMAND ----------

FLAG_TYPE = "total"
FIT_END, BAND_END, TEST_START = date(2022, 7, 4), date(2023, 7, 2), date(2023, 7, 3)
BAND_Q = 0.025
TEST_EPISODES = ["panama_drought", "red_sea", "hormuz", "bab_2026", "suez_return"]
LAGS = [1, 2, 3, 4, YEAR]
FILLED = [k for k in LAGS if k != 1]
NAIVE, NAIVE_MISSING = f"lag_{YEAR}", f"lag_{YEAR}_missing"
FEATS_NUM = [f"lag_{k}" for k in LAGS] + ["week_of_year"] + [f"lag_{k}_missing" for k in FILLED]
EP = {e.name: e for e in EPISODES}
assert set(TEST_EPISODES) <= set(EP) and TEST_START == BAND_END + timedelta(days=1)

lag_cols = ",\n           ".join(
    "l1.y AS lag_1" if k == 1 else f"COALESCE(l{k}.y, l1.y) AS lag_{k}, CAST(l{k}.y IS NULL AS INT) AS lag_{k}_missing"
    for k in LAGS)
lag_joins = "\n    ".join(
    f"LEFT JOIN wk AS l{k} ON l{k}.chokepoint = t.chokepoint AND l{k}.week_idx = t.week_idx - {k}" for k in LAGS)
feats = land(sql(f"""
    WITH wk AS (
        SELECT chokepoint, week_start, log1p(transits) AS y,
               CAST(datediff(week_start, (SELECT MIN(week_start) FROM {{gold_weekly_transits}})) / 7 AS INT) AS week_idx
        FROM {{gold_weekly_transits}}
        WHERE ship_type = '{FLAG_TYPE}'
    )
    SELECT t.chokepoint, t.week_start, t.week_idx, t.y AS target, weekofyear(t.week_start) AS week_of_year,
           {lag_cols}
    FROM wk AS t
    {lag_joins}
    WHERE t.y IS NOT NULL AND l1.y IS NOT NULL
"""), "gold_flag_features",
    "Early-flag model features: log1p weekly mean daily transits (all ships) per chokepoint, with lags "
    "1-4 and 52 joined on a week index (missing older lags filled with lag 1 and flagged)",
    cluster_by=["chokepoint"])

q = sql(f"""
    SELECT COUNT(*) AS n_rows, COUNT(DISTINCT chokepoint, week_start) AS n_keys,
           COUNT(DISTINCT chokepoint, week_idx) AS n_idx_keys, COUNT(DISTINCT chokepoint) AS n_chokepoints,
           (SELECT COUNT(*) FROM {{gold_weekly_transits}} WHERE ship_type = '{FLAG_TYPE}') AS n_gold,
           SUM(IF(week_start < DATE'{FIT_END}', 1, 0)) AS n_fit,
           SUM(IF(week_start BETWEEN DATE'{FIT_END}' AND DATE'{BAND_END}', 1, 0)) AS n_band,
           SUM(IF(week_start < DATE'{TEST_START}', 1, 0)) AS n_refit,
           SUM(IF(week_start >= DATE'{TEST_START}', 1, 0)) AS n_test,
           MIN(week_start) AS first_week, MAX(week_start) AS last_week,
           {', '.join(f'SUM(lag_{k}_missing) AS filled_{k}' for k in FILLED)}
    FROM {{gold_flag_features}}
""").first()
assert q["n_keys"] == q["n_rows"], "duplicate (chokepoint, week_start) in gold_flag_features"
assert q["n_idx_keys"] == q["n_rows"], "duplicate (chokepoint, week_idx) in gold_flag_features: two weeks share an index, so the lags would be wrong"
assert q["n_chokepoints"] == 28, f"expected 28 chokepoints, got {q['n_chokepoints']}"
assert not {"year", "month"} & set(feats.columns)
LAST_WEEK = q["last_week"]
print("gates passed: (chokepoint, week_start) and (chokepoint, week_idx) are each unique, 28 chokepoints")
print(f"gold_flag_features: {q['n_rows']:,} chokepoint-weeks ({q['first_week']} to {LAST_WEEK}); "
      f"{q['n_gold'] - q['n_rows']:,} of {q['n_gold']:,} gold weeks dropped for having no value the week before")
print("older lags filled with lag 1: " + ", ".join(f"lag {k}: {q[f'filled_{k}']:,}" for k in FILLED))
print(f"fit:   weeks before {FIT_END}: {q['n_fit']:,} rows")
print(f"band:  {FIT_END} to {BAND_END}: {q['n_band']:,} rows (their errors set the band)")
print(f"refit: weeks before {TEST_START}: {q['n_refit']:,} rows")
print(f"test:  {TEST_START} to {LAST_WEEK}: {q['n_test']:,} rows")
for name in TEST_EPISODES:
    lo, hi = EP[name].affected()
    print(f"  window {name:<15} {lo} to {hi} at {', '.join(EP[name].chokepoints())}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Fit, then the test weeks against the two baselines
# MAGIC A Spark ML pipeline: `StringIndexer` and `OneHotEncoder` for the chokepoint, `VectorAssembler`,
# MAGIC then `GBTRegressor` (gradient-boosted trees, default settings, seed 42). Some Serverless versions
# MAGIC cannot run Spark ML; if either fit fails there, the notebook prints why and fits both splits with
# MAGIC scikit-learn's `HistGradientBoostingRegressor` on the same features instead, so the band and the
# MAGIC test weeks always come from one engine. The engine used is printed.
# MAGIC
# MAGIC The error table has one row per chokepoint that a test episode touches, one for all the other
# MAGIC chokepoints together, and one overall. A log error of 0.10 is roughly a 10% miss.

# COMMAND ----------

KEEP = ["chokepoint", "week_start", "target", "lag_1", NAIVE, NAIVE_MISSING]
SPLITS = {"fit": feats.filter(F.col("week_start") < F.lit(FIT_END)),
          "band": feats.filter(F.col("week_start").between(F.lit(FIT_END), F.lit(BAND_END))),
          "refit": feats.filter(F.col("week_start") < F.lit(TEST_START)),
          "test": feats.filter(F.col("week_start") >= F.lit(TEST_START))}


def fit_spark_ml(train: SparkDF, score: SparkDF):
    """Fit the Spark ML pipeline on train; return (model, forecasts for score as pandas, model settings)."""
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
    from pyspark.ml.regression import GBTRegressor
    gbt = GBTRegressor(featuresCol="features", labelCol="target", seed=42)
    pm = Pipeline(stages=[
        StringIndexer(inputCol="chokepoint", outputCol="chokepoint_ix", handleInvalid="keep"),
        OneHotEncoder(inputCol="chokepoint_ix", outputCol="chokepoint_oh", handleInvalid="keep"),
        VectorAssembler(inputCols=["chokepoint_oh", *FEATS_NUM], outputCol="features"),
        gbt,
    ]).fit(train)
    pred = pm.transform(score).select(*KEEP, F.col("prediction").alias("forecast")).toPandas()
    params = {"maxIter": gbt.getMaxIter(), "maxDepth": gbt.getMaxDepth(), "stepSize": gbt.getStepSize(),
              "maxBins": gbt.getMaxBins(), "subsamplingRate": gbt.getSubsamplingRate(),
              "lossType": gbt.getLossType(), "seed": 42}
    return pm, pred, params


def fit_sklearn(train: SparkDF, score: SparkDF):
    """The fallback: the same features through scikit-learn on pandas."""
    from sklearn.compose import ColumnTransformer
    from sklearn.ensemble import HistGradientBoostingRegressor
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import OneHotEncoder as SkOHE
    cols = ["chokepoint", *FEATS_NUM]
    tr = train.select(*cols, "target").toPandas()
    hgb = HistGradientBoostingRegressor(random_state=42)
    sk = make_pipeline(
        ColumnTransformer([("chokepoint", SkOHE(handle_unknown="ignore", sparse_output=False), ["chokepoint"])],
                          remainder="passthrough"),
        hgb,
    ).fit(tr[cols], tr["target"])
    pred = score.select(*KEEP, *[c for c in cols if c not in KEEP]).toPandas()
    pred["forecast"] = sk.predict(pred[cols])
    return sk, pred[[*KEEP, "forecast"]], hgb.get_params()


def fit_both(fit_fn):
    """Fit for the band year, then refit for the test weeks, with one engine."""
    _, band, params = fit_fn(SPLITS["fit"], SPLITS["band"])
    mdl, test, _ = fit_fn(SPLITS["refit"], SPLITS["test"])
    return mdl, band, test, params


SK_ENGINE = "scikit-learn HistGradientBoostingRegressor"
t0 = time.time()
try:
    model, band_pred, test_pred, MODEL_PARAMS = fit_both(fit_spark_ml)
    ENGINE = "Spark ML GBTRegressor"
except Exception as e:  # Serverless before environment 4 has no pyspark.ml under Spark Connect
    print(f"Spark ML failed here ({type(e).__name__}: {str(e)[:160]}); fitting both splits with scikit-learn")
    model, band_pred, test_pred, MODEL_PARAMS = fit_both(fit_sklearn)
    ENGINE = f"{SK_ENGINE} (fallback)"
for p in (band_pred, test_pred):
    p["week_start"] = pd.to_datetime(p["week_start"]).dt.date
    p["error"] = p["target"] - p["forecast"]
test_pred = test_pred.sort_values(["chokepoint", "week_start"]).reset_index(drop=True)
assert FIT_END <= band_pred["week_start"].min() and band_pred["week_start"].max() <= BAND_END
assert test_pred["week_start"].min() >= TEST_START
print(f"engine: {ENGINE} | fitted twice in {time.time() - t0:.0f}s | settings: "
      + ", ".join(f"{k}={v}" for k, v in MODEL_PARAMS.items() if k in
                  ("maxIter", "maxDepth", "stepSize", "max_iter", "max_depth", "learning_rate", "max_leaf_nodes")))


def mae_rmse(e) -> tuple[float, float]:
    e = np.asarray(e, dtype=float)
    return float(np.mean(np.abs(e))), float(np.sqrt(np.mean(e ** 2)))


def compare(model_mae: float, naive_mae: float) -> str:
    rel = model_mae / naive_mae - 1
    return "beats" if rel <= -0.05 else "loses to" if rel >= 0.05 else "is about the same as"


EVENT_CPS = list(dict.fromkeys(cp for n in TEST_EPISODES for cp in EP[n].chokepoints()))
n_other = test_pred.loc[~test_pred["chokepoint"].isin(EVENT_CPS), "chokepoint"].nunique()
OTHER = f"the other {n_other} chokepoints"
test_pred["group"] = np.where(test_pred["chokepoint"].isin(EVENT_CPS), test_pred["chokepoint"], OTHER)
rows = []
for g, d in [("all chokepoints", test_pred), *[(g, test_pred[test_pred["group"] == g]) for g in [*EVENT_CPS, OTHER]]]:
    both = d[d[NAIVE_MISSING] == 0]
    m_mae, m_rmse = mae_rmse(both["error"])
    n_mae, n_rmse = mae_rmse(both["target"] - both[NAIVE])
    p_mae, p_rmse = mae_rmse(both["target"] - both["lag_1"])
    rows.append({"group": g, "test_weeks": len(d), "weeks_with_lag_52": len(both),
                 "model_mae": m_mae, "naive_mae": n_mae, "last_week_mae": p_mae,
                 "model_rmse": m_rmse, "naive_rmse": n_rmse, "last_week_rmse": p_rmse,
                 "model_mae_all_weeks": mae_rmse(d["error"])[0],
                 "model_vs_naive": compare(m_mae, n_mae) if len(both) else "no common weeks",
                 "model_vs_last_week": compare(m_mae, p_mae) if len(both) else "no common weeks"})
METRICS = pd.DataFrame(rows)
table(METRICS.round(3), n=len(METRICS))
ALL = METRICS.iloc[0]
BAND_MAE = mae_rmse(band_pred["error"])[0]
print(f"test {TEST_START} to {LAST_WEEK}, {int(ALL['weeks_with_lag_52']):,} chokepoint-weeks with a known lag 52 "
      f"(log scale):")
print(f"  planned baseline: the model (MAE {ALL['model_mae']:.3f}, RMSE {ALL['model_rmse']:.3f}) {ALL['model_vs_naive']} "
      f"the same week last year (MAE {ALL['naive_mae']:.3f}, RMSE {ALL['naive_rmse']:.3f})")
print(f"  added after the plan, a harder bar: the model {ALL['model_vs_last_week']} last week's value carried forward "
      f"(MAE {ALL['last_week_mae']:.3f}, RMSE {ALL['last_week_rmse']:.3f})")
print(f"  a typical miss of about {100 * np.expm1(ALL['model_mae']):.0f}% for the model, "
      f"{100 * np.expm1(ALL['naive_mae']):.0f}% for same-week-last-year and "
      f"{100 * np.expm1(ALL['last_week_mae']):.0f}% for last week; model MAE on all {int(ALL['test_weeks']):,} test "
      f"weeks {ALL['model_mae_all_weeks']:.3f}; on the band year {BAND_MAE:.3f}")
for col, label in [("model_vs_naive", "same week last year"), ("model_vs_last_week", "last week (added)")]:
    verbs = METRICS.iloc[1:][col].value_counts()
    print(f"  by group ({len(METRICS) - 1}), against {label}: the model "
          + ", ".join(f"{verb} it in {n}" for verb, n in verbs.items()))

# COMMAND ----------

# MAGIC %md
# MAGIC ### The flags: how late in each episode, and how often outside them
# MAGIC The band comes from the band-year errors only. The first table gives, for each test episode and
# MAGIC chokepoint, the first flagged week in the episode's window and how many weeks after the episode's
# MAGIC start it came (negative = before the listed start, inside the window's lead weeks). `measured`
# MAGIC is the all-ship change from `gold_episode_shifts`. A drop-only flag can only catch a chokepoint
# MAGIC whose traffic fell, so rows where traffic rose (the Cape during the Red Sea attacks, Suez when
# MAGIC ships return) are expected to stay unflagged.
# MAGIC
# MAGIC Then the false-flag rate with its counts, and every flag outside the windows.

# COMMAND ----------

BAND = lower_band(band_pred["error"].to_numpy(), BAND_Q)
WINDOWS = event_windows(EPISODES, TEST_EPISODES)
cps, weeks = test_pred["chokepoint"].tolist(), test_pred["week_start"].tolist()
test_pred["flagged"] = test_pred["error"].to_numpy() < BAND
test_pred["outside"] = outside_windows(cps, weeks, WINDOWS)
FF_RATE, FF_K, FF_N = false_flag_rate(test_pred["flagged"].to_numpy(), test_pred["outside"].to_numpy())
print(f"lower band: error < {BAND:.3f} (log scale), i.e. actual more than {100 * -np.expm1(BAND):.0f}% below the "
      f"forecast | the {BAND_Q:.1%} quantile of {len(band_pred):,} band-year errors")

FIRST = pd.DataFrame(first_flags(cps, weeks, test_pred["flagged"].to_numpy(), EPISODES, TEST_EPISODES))
FIRST["weeks_after_start"] = pd.to_numeric(FIRST["weeks_after_start"]).astype("Int64")
in_window = []
for _, r in FIRST.iterrows():
    lo, hi = EP[r["episode"]].affected()
    d = test_pred[(test_pred["chokepoint"] == r["chokepoint"]) & (test_pred["week_start"] >= lo)
                  & (test_pred["week_start"] <= hi)]
    in_window.append((f"{lo} to {hi}", len(d), int(d["flagged"].sum())))
FIRST["window"], FIRST["weeks_scored"], FIRST["flags_in_window"] = zip(*in_window, strict=True)
tot = sql("SELECT episode, chokepoint, change, z FROM {gold_episode_shifts} WHERE ship_type = 'total'").toPandas()
FIRST = FIRST.merge(tot, on=["episode", "chokepoint"], how="left")
FIRST["measured"] = [("real drop" if c < 0 else "real rise") if verdict(c, z) == "real" else verdict(c, z)
                     for c, z in zip(FIRST["change"], FIRST["z"], strict=True)]
FIRST_COLS = ["episode", "chokepoint", "start", "window", "measured", "change", "weeks_scored", "flags_in_window",
              "first_flag", "weeks_after_start"]
table(FIRST[FIRST_COLS].round({"change": 1}), n=len(FIRST))

def from_start(n: int, bare: bool = False) -> str:
    """'in the start week' ('the start week' if bare), '1 week after the start', '3 weeks before the start'."""
    if n == 0:
        return "the start week" if bare else "in the start week"
    return f"{abs(n)} week{'' if abs(n) == 1 else 's'} {'before' if n < 0 else 'after'} the start"


drops = FIRST[FIRST["measured"] == "real drop"]
caught = drops[drops["first_flag"].notna()]
rest = FIRST[FIRST["measured"] != "real drop"]
lags = caught["weeks_after_start"].astype(int)
LAG_RANGE = (f"from {from_start(lags.min(), bare=True)} to {from_start(lags.max(), bare=True)}"
             if lags.min() != lags.max()
             else from_start(lags.min())) if len(caught) else ""
print(f"real drops (all ships): {len(caught)} of {len(drops)} chokepoint-episodes flagged"
      + (f", first flag {LAG_RANGE}" if len(caught) else ""))
for _, r in drops.iterrows():
    when = ("never flagged" if pd.isna(r["first_flag"])
            else f"first flag {r['first_flag']} ({from_start(int(r['weeks_after_start']))})")
    print(f"  {r['episode']:<15} {r['chokepoint']:<22} change {r['change']:+.1f}/day | {when}")
rest_hit = rest[rest["flags_in_window"] > 0]
print(f"no measured real drop: {len(rest_hit)} of {len(rest)} chokepoint-episodes had in-window flags anyway "
      f"({int(rest['flags_in_window'].sum())} flags: "
      + (", ".join(f"{r['episode']} at {r['chokepoint']} {r['flags_in_window']} ({r['measured']})"
                   for _, r in rest_hit.iterrows()) or "none") + ")")

shared = []
for _, r in test_pred[test_pred["flagged"]].iterrows():
    names = [n for n in TEST_EPISODES if r["chokepoint"] in EP[n].chokepoints()
             and EP[n].affected()[0] <= r["week_start"] <= EP[n].affected()[1]]
    if len(names) > 1:
        shared.append(f"{r['chokepoint']} {r['week_start']} ({', '.join(names)})")
print(f"flagged weeks inside more than one episode window, counted once per episode above: {len(shared)}"
      + (f": {'; '.join(shared)}" if shared else ""))
print(f"\nfalse-flag rate: {FF_K} flagged of {FF_N:,} chokepoint-weeks outside every window = {FF_RATE:.2%}")

OUT = test_pred[test_pred["flagged"] & test_pred["outside"]].copy()
OUT["actual_per_day"] = np.expm1(OUT["target"])
OUT["forecast_per_day"] = np.expm1(OUT["forecast"])
OUT["vs_forecast_pct"] = 100 * np.expm1(OUT["error"])
OUT_COLS = ["chokepoint", "week_start", "actual_per_day", "forecast_per_day", "vs_forecast_pct"]
print(f"every flag outside the windows ({len(OUT)}), by chokepoint: "
      + (", ".join(f"{cp} {n}" for cp, n in OUT["chokepoint"].value_counts().items()) or "none"))
table(OUT[OUT_COLS].round(1), n=max(len(OUT), 1))

scores = land(spark.createDataFrame(
    test_pred[["chokepoint", "week_start", "target", "forecast", "error", "flagged", "outside"]]
    .rename(columns={"target": "actual"}),
    schema="chokepoint STRING, week_start DATE, actual DOUBLE, forecast DOUBLE, error DOUBLE, "
           "flagged BOOLEAN, outside BOOLEAN"),
    "gold_flag_scores",
    "Early-flag model test weeks: actual and forecast log1p mean daily transits (all ships), error, "
    "whether the week was flagged (error below the band-year 2.5% quantile) and whether it lies outside "
    "every test episode window", cluster_by=["chokepoint"])
q = scores.agg(F.count("*").alias("n"), F.sum(F.col("flagged").cast("int")).alias("k")).first()
assert q["n"] == len(test_pred) and q["k"] == int(test_pred["flagged"].sum()), "gold_flag_scores differs from the scores"
print(f"gold_flag_scores: {q['n']:,} rows, {q['k']} flagged")

# COMMAND ----------

CHART_CPS = ["Suez Canal", "Strait of Hormuz"]
fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.1, subplot_titles=CHART_CPS)
for row, cp in enumerate(CHART_CPS, 1):
    d = test_pred[test_pred["chokepoint"] == cp]
    x = pd.to_datetime(d["week_start"])
    first = row == 1
    fig.add_trace(go.Scatter(x=x, y=np.expm1(d["forecast"] + BAND), mode="lines", name="lower band",
                             line=dict(color=MUTED, width=1, dash="dot"), legendgroup="band", showlegend=first),
                  row=row, col=1)
    fig.add_trace(go.Scatter(x=x, y=np.expm1(d["forecast"]), mode="lines", name="forecast", fill="tonexty",
                             fillcolor="rgba(168,166,158,0.22)", line=dict(color=PALETTE[0], width=1.5),
                             legendgroup="forecast", showlegend=first), row=row, col=1)
    fig.add_trace(go.Scatter(x=x, y=np.expm1(d["target"]), mode="lines", name="actual",
                             line=dict(color=INK, width=1.8), legendgroup="actual", showlegend=first), row=row, col=1)
    f = d[d["flagged"]]
    fig.add_trace(go.Scatter(x=pd.to_datetime(f["week_start"]), y=np.expm1(f["target"]), mode="markers",
                             name="flagged week", marker=dict(color=NEG, size=9, symbol="circle-open", line=dict(width=2)),
                             legendgroup="flag", showlegend=first), row=row, col=1)
    for name in TEST_EPISODES:
        if cp in EP[name].chokepoints():
            lo, hi = EP[name].affected()
            fig.add_vrect(x0=max(lo, TEST_START), x1=min(hi, LAST_WEEK), fillcolor=NEUTRAL, opacity=0.15,
                          line_width=0, annotation_text=name, annotation_position="top left",
                          annotation_font=dict(size=11, color=INK2), row=row, col=1)
    fig.update_yaxes(title_text="ships per day", row=row, col=1)
n_cp = {cp: int(test_pred.loc[test_pred["chokepoint"] == cp, "flagged"].sum()) for cp in CHART_CPS}
fig.update_layout(title="One-week-ahead forecast and flags, test period")
show(fig, height=640, subtitle=(
    f"{ENGINE}; all ships, weekly mean. Grey bands: test episode windows. Flagged weeks: "
    + ", ".join(f"{cp} {n}" for cp, n in n_cp.items())
    + f".<br>A week is flagged when it is more than {100 * -np.expm1(BAND):.0f}% below the forecast "
      f"(log scale, band-year {BAND_Q:.1%} quantile)."))
FLAG_FIG = fig

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. MLflow: the run, its metrics and the registered model
# MAGIC The run records the splits, features, engine and band quantile as parameters; the errors (model and
# MAGIC baseline, overall and per group), the band, the false-flag rate and the flag counts as metrics; and
# MAGIC the chart and tables as files. On Databricks it goes to the experiment
# MAGIC `/Users/<you>/shipping_chokepoint_flags`, and with Delta writes on the refitted model is registered
# MAGIC in Unity Catalog as `chokepoint_forecaster` in this notebook's schema. Locally the run goes to a
# MAGIC scratch file store and nothing is registered. Each step that can fail on a given runtime (logging a
# MAGIC Spark model, the registry) prints what happened and lets the notebook carry on. If the Spark model
# MAGIC cannot be logged
# MAGIC on Databricks with Delta writes on (the only case that registers), a scikit-learn model refitted
# MAGIC on the same weeks is logged in its place for registration, and the notebook says that its engine
# MAGIC is not the one that produced the scores.

# COMMAND ----------

MODEL_INFO, MODEL_ENGINE, RUN_ID, REGISTERED = None, None, None, None
REGISTER_FALLBACK = ON_DATABRICKS and WRITE_DELTA  # only then is a model registered, so a stand-in is worth fitting


def slug(s: str) -> str:
    return "".join(c if c.isalnum() else "_" for c in s.lower()).strip("_")


try:
    import mlflow
except ImportError:
    mlflow = None
    print("mlflow not installed here: run not logged")
if mlflow is not None:
    try:
        if ON_DATABRICKS:
            mlflow.set_tracking_uri("databricks")
            user = spark.sql("SELECT current_user()").first()[0]
            EXPERIMENT = f"/Users/{user}/shipping_chokepoint_flags"
        else:
            os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")  # local runs only; Databricks tracks the run
            mlflow.set_tracking_uri("file:" + os.path.join(tempfile.gettempdir(), "shipping_mlruns_local"))
            EXPERIMENT = "shipping_chokepoint_flags"
        mlflow.set_experiment(EXPERIMENT)
        with mlflow.start_run(run_name="chokepoint_early_flag") as run:
            RUN_ID = run.info.run_id
            mlflow.log_params({
                "engine": ENGINE, "target": f"log1p mean daily transits, ship_type={FLAG_TYPE}",
                "features": ", ".join(["chokepoint (one-hot)", *FEATS_NUM]),
                "fit_weeks": f"before {FIT_END}", "band_weeks": f"{FIT_END} to {BAND_END}",
                "refit_weeks": f"before {TEST_START}", "test_weeks": f"{TEST_START} to {LAST_WEEK}",
                "band_quantile": BAND_Q, "test_episodes": ", ".join(TEST_EPISODES), "hf_revision": HF_SHA,
                **{f"model_{k}": v for k, v in MODEL_PARAMS.items()},
            })
            metrics = {"band_lower_log": BAND, "false_flag_rate": FF_RATE, "n_flags": int(test_pred["flagged"].sum()),
                       "n_flags_outside": FF_K, "n_weeks_outside": FF_N, "n_test_weeks": len(test_pred),
                       "band_year_mae_model": BAND_MAE, "real_drops_flagged": len(caught), "real_drops": len(drops)}
            for _, r in METRICS.iterrows():
                g = "all" if r["group"] == "all chokepoints" else slug(r["group"])
                for m in ("model_mae", "naive_mae", "last_week_mae", "model_rmse", "naive_rmse", "last_week_rmse"):
                    metrics[f"test_{m}_{g}"] = r[m]
            mlflow.log_metrics({k: float(v) for k, v in metrics.items()})
            mlflow.log_figure(FLAG_FIG, "flags_suez_hormuz.html")
            mlflow.log_text(FIRST[FIRST_COLS].to_csv(index=False), "first_flags.csv")
            mlflow.log_text(OUT[OUT_COLS].to_csv(index=False), "out_of_window_flags.csv")
            mlflow.log_text(METRICS.to_csv(index=False), "errors_by_group.csv")
            try:
                from mlflow.models import infer_signature
                x_sample = SPLITS["test"].select("chokepoint", *FEATS_NUM).limit(5).toPandas()
                sig = infer_signature(x_sample, test_pred["forecast"].to_numpy()[:len(x_sample)])
            except Exception as e:
                sig = None
                print(f"no model signature ({type(e).__name__}: {str(e)[:160]}); Unity Catalog will refuse it")
            try:
                if ENGINE.startswith("Spark"):
                    import mlflow.spark
                    MODEL_INFO = mlflow.spark.log_model(
                        model, "model", signature=sig,
                        dfs_tmpdir=f"{LANDING}/_mlflow_tmp" if WRITE_DELTA else None)
                else:
                    import mlflow.sklearn
                    MODEL_INFO = mlflow.sklearn.log_model(model, "model", signature=sig)
                MODEL_ENGINE = ENGINE
                print(f"model logged ({MODEL_ENGINE}): {MODEL_INFO.model_uri}")
            except Exception as e:  # e.g. Spark model writes need Hadoop natives on Windows, or a volume on Serverless
                print(f"model not logged ({type(e).__name__}: {str(e)[:200]}); the run keeps its "
                      "parameters, metrics and files")
            if MODEL_INFO is None and REGISTER_FALLBACK and ENGINE.startswith("Spark"):
                # Registration needs a loggable model; the scores and metrics above stay the Spark model's.
                try:
                    import mlflow.sklearn
                    sk_model, _, _ = fit_sklearn(SPLITS["refit"], SPLITS["test"])
                    MODEL_INFO = mlflow.sklearn.log_model(sk_model, "model_sklearn", signature=sig)
                    MODEL_ENGINE = f"{SK_ENGINE} (refitted for registration)"
                    print(f"NOTE: the Spark ML model could not be logged, so a {SK_ENGINE} refitted on the same "
                          f"weeks (before {TEST_START}) is logged in its place: {MODEL_INFO.model_uri}. "
                          f"Its engine differs from the engine that produced every score and metric above "
                          f"({ENGINE}); the registration step below says whether it was registered.")
                except Exception as e:
                    print(f"scikit-learn model for registration not logged ({type(e).__name__}: {str(e)[:200]})")
            mlflow.log_param("logged_model_engine", MODEL_ENGINE or "none")
        print(f"MLflow run logged: {RUN_ID} | experiment {EXPERIMENT} | {len(metrics)} metrics")
    except Exception as e:  # the tracking server or the experiment path refused the run
        print(f"MLflow run not logged ({type(e).__name__}: {str(e)[:200]})")

if MODEL_INFO is None:
    print("model registration skipped: no model was logged")
elif not ON_DATABRICKS:
    print("model registration skipped: local run (the Unity Catalog registry is on Databricks only)")
elif not WRITE_DELTA:
    print("model registration skipped: Delta writes are off, so there is no Unity Catalog schema to register into")
else:
    try:
        mlflow.set_registry_uri("databricks-uc")
        mv = mlflow.register_model(MODEL_INFO.model_uri, N("chokepoint_forecaster"))
        REGISTERED = f"{N('chokepoint_forecaster')} version {mv.version}"
        print(f"registered {REGISTERED} | engine: {MODEL_ENGINE}"
              + ("" if MODEL_ENGINE == ENGINE else f" | NOT the scoring engine ({ENGINE})"))
    except Exception as e:
        print(f"model registration failed ({type(e).__name__}: {str(e)[:200]}); the run and its model are "
              "logged but not registered")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. What the data does and doesn't say
# MAGIC The findings below are printed from this run's tables, not typed in, so they follow the data.

# COMMAND ----------

print(f"Rerouting (Spark SQL, matched to route_shift within {MATCH_TOL:g}):")
for t in MAIN_TYPES:
    print(f"  Red Sea, {TYPE_LABEL[t]}: {ALTS} ships gained per {ROUTE0} ship lost = {ratio_text(red[t])}")
h = hz.loc["total"]
print(f"  Hormuz, all ships: {num(h['change'], '+.1f')} ships/day ({verdict(h['change'], h['z'])}, "
      f"{h['method']} method), against {num(h['before'])}/day before; the plain mean over weeks "
      f"{SETTLED[0]}-{SETTLED[-1]} was {num(h['settled_level'])}/day")
print(f"\nEarly flag ({ENGINE}, test {TEST_START} to {LAST_WEEK}):")
print(f"  forecast error (planned baseline): the model {ALL['model_vs_naive']} the same week last year "
      f"(MAE {ALL['model_mae']:.3f} vs {ALL['naive_mae']:.3f}, log scale)")
print(f"  forecast error (added after the plan; a harder bar): the model {ALL['model_vs_last_week']} last week's "
      f"value carried forward (MAE {ALL['model_mae']:.3f} vs {ALL['last_week_mae']:.3f})")
cats = FIRST["measured"].value_counts()
print(f"  {len(FIRST)} episode-chokepoint pairs scored: " + ", ".join(f"{n} {c}" for c, n in cats.items()))
print(f"  real drops flagged: {len(caught)} of {len(drops)}"
      + (f"; the first flag came {LAG_RANGE}" if len(caught) else ""))
missed = drops[drops["first_flag"].isna()]
if len(missed):
    print("  real drops not flagged: " + ", ".join(f"{r['episode']} at {r['chokepoint']}" for _, r in missed.iterrows()))
print(f"  pairs without a measured drop: {len(rest_hit)} of {len(rest)} had in-window flags "
      f"({int(rest['flags_in_window'].sum())} flags in all)")
print(f"  flagged weeks counted in more than one episode window: {len(shared)}")
inw = test_pred[test_pred["flagged"] & ~test_pred["outside"]]
inw_by = inw.groupby("chokepoint")["target"].agg(["size", "median"]).sort_values("size", ascending=False)
print(f"  in-window flags by chokepoint ({len(inw)} in all; median actual ships/day of the flagged weeks): "
      + ", ".join(f"{cp} {int(r['size'])} ({np.expm1(r['median']):.1f}/day)" for cp, r in inw_by.iterrows()))
print(f"  false-flag rate: {FF_RATE:.2%} ({FF_K} of {FF_N:,} chokepoint-weeks outside every window); "
      f"{len(OUT)} out-of-window flags are listed in section 8")
if len(OUT):
    top = OUT["chokepoint"].value_counts()
    print(f"  {top.index[0]} alone has {top.iloc[0]} of the {len(OUT)} out-of-window flags; "
          f"{(top > 0).sum()} of {test_pred['chokepoint'].nunique()} chokepoints have at least one")

# COMMAND ----------

# MAGIC %md
# MAGIC **What it doesn't say**
# MAGIC - **Recent weeks can still change.** IMF PortWatch revises its newest days when it re-publishes,
# MAGIC   so the last weeks, and the live episodes (`bab_2026`, `suez_return`), can move on a later fetch.
# MAGIC   The pinned dataset revision makes this run repeatable, not final.
# MAGIC - **The backtest is not a live replay.** The flag scores use today's PortWatch counts, after every
# MAGIC   revision, and treat each week's count as known the moment the week ends. A live flag would wait
# MAGIC   for PortWatch to publish the week and would see the first, unrevised counts, so it would come
# MAGIC   later than the backtest says and could differ.
# MAGIC - **One model and one band for very different chokepoints.** The band is a single relative width,
# MAGIC   set on all 28 chokepoints together, so a chokepoint with naturally jumpy weekly counts can be
# MAGIC   flagged more often than a steady one. The out-of-window list shows where the flags fall.
# MAGIC - **The planned baseline is a low bar.** It was fixed in advance as the same week a year earlier.
# MAGIC   The model also sees last week's count, which that baseline does not, so a win over it shows the
# MAGIC   model is usable, not that it is good. The last-week baseline was added after the plan as the
# MAGIC   harder test; its result is printed above next to the planned one.
# MAGIC - **"Early" means within the episode, not ahead of it.** The forecast uses last week's count, so a
# MAGIC   flag can come no sooner than the first week whose traffic actually fell; a flag before the listed
# MAGIC   start means traffic fell before that date.
# MAGIC - **The episode list is hand-made.** A flag outside every window is counted as false, but some may
# MAGIC   be real events that `EPISODES` does not list; that is why each one is printed.
# MAGIC - **Port-level warnings are a separate model.** The repo's weekly port disruption warning
# MAGIC   (LightGBM, port by port) is described in
# MAGIC   [`src/ml/disruption_warning/README.md`](https://github.com/Zanderl1987/ShippingDataPipeline/blob/main/src/ml/disruption_warning/README.md).
