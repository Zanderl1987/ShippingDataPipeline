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
# MAGIC
# MAGIC Run on **Serverless** compute (not a SQL warehouse). Widgets set the catalog, the schema, whether
# MAGIC tables are written to Unity Catalog or kept as session views, and the dataset revision to read.

# COMMAND ----------

# MAGIC %pip install -q "plotly>=5.22" "polars>=1.0" "mlflow-skinny[databricks]>=2.16"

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

import pandas as pd
import plotly.graph_objects as go
import plotly.io as pio
import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download

ON_DATABRICKS = "dbutils" in globals()

if ON_DATABRICKS:
    dbutils.widgets.text("catalog", "workspace", "Catalog")  # noqa: F821
    dbutils.widgets.text("schema", "shipping", "Schema")  # noqa: F821
    dbutils.widgets.dropdown("write_delta", "yes", ["yes", "no"], "Write Delta tables")  # noqa: F821
    dbutils.widgets.text("hf_revision", "main", "Hugging Face revision")  # noqa: F821
    W = {k: dbutils.widgets.get(k) for k in ["catalog", "schema", "write_delta", "hf_revision"]}  # noqa: F821
else:
    W = {"catalog": "workspace", "schema": "shipping", "write_delta": "no", "hf_revision": "main"}
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[4]").appName("shipping_lakehouse")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.sql.shuffle.partitions", "8")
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


# ---- the repo's reference module and its Spark SQL rebuild ----
NOTEBOOK_DIR = os.getcwd()
REPO_ROOT = os.path.abspath(os.path.join(NOTEBOOK_DIR, "..", ".."))
for p in (REPO_ROOT, NOTEBOOK_DIR):
    if p not in sys.path:
        sys.path.insert(0, p)
from route_shift_spark import weekly_transits_sql  # noqa: E402

from src.ml.route_shift.episodes import SHIP_TYPES  # noqa: E402

# ---- the dataset, pinned to one commit ----
REPO = "ZanderL1337/shipping-data-pipeline"
SOURCES = ["chokepoint_transits", "chokepoint_profiles", "port_weekly"]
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
show(fig, subtitle="From gold_weekly_transits. Suez and Bab el-Mandeb fall from December 2023 as the Cape "
                   "of Good Hope rises.")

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
        if path:
            shutil.rmtree(path, ignore_errors=True)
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

    def trigger() -> tuple[int, int]:
        """Run the stream once over every unseen file; return (rows reported by the query, rows added)."""
        before = stream_rows()
        w = (spark.readStream.schema(STREAM_SCHEMA).parquet(STREAM_SRC)
             .withColumn("_streamed_at", F.current_timestamp())
             .writeStream.option("checkpointLocation", CHECKPOINT).trigger(availableNow=True))
        query = w.toTable(N("bronze_transits_stream")) if WRITE_DELTA else w.format("parquet").start(SINK)
        query.awaitTermination()
        reported = sum(int(p["numInputRows"]) for p in query.recentProgress)
        return reported, stream_rows() - before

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
        print(f"{name:<18}{n_file:>12,}{reported:>12,}{added:>12,}")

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
