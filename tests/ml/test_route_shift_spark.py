from __future__ import annotations

import math
import sys
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from src.ml.route_shift.episodes import Episode, measure, transfers, weekly_transits
from tests.ml.test_route_shift import FIRST, STEP, _daily

pytest.importorskip("pyspark")
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "notebooks" / "databricks"))

import route_shift_spark as rss

MEASURE_KEYS = ["episode", "chokepoint", "ship_type"]
END = FIRST + timedelta(days=5 * 365)  # the day after _daily's last day
_SPARK_TYPES = ((pl.Date, "DATE"), (pl.Datetime, "TIMESTAMP"), (pl.String, "STRING"),
                (pl.Float64, "DOUBLE"), (pl.Int64, "BIGINT"), (pl.Boolean, "BOOLEAN"))


@pytest.fixture(scope="module")
def spark() -> Iterator[Any]:
    from pyspark.sql import SparkSession

    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("SPARK_LOCAL_HOSTNAME", "localhost")
        mp.setenv("PYSPARK_PYTHON", sys.executable)
        session = (
            SparkSession.builder.master("local[2]")
            .appName("test_route_shift_spark")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.ansi.enabled", "true")
            .getOrCreate()
        )
        yield session
        session.stop()


def _register(spark: Any, df: pl.DataFrame, name: str) -> None:
    schema = ", ".join(
        f"{col} {next(sql for t, sql in _SPARK_TYPES if dtype == t)}"
        for col, dtype in df.schema.items()
    )
    spark.createDataFrame(df.rows(), schema).createOrReplaceTempView(name)


def _monday(d: Any) -> Any:
    return d - timedelta(days=d.weekday())


@pytest.fixture(scope="module")
def gappy() -> tuple[pl.DataFrame, list[Episode], pl.DataFrame]:
    """Four chokepoints with dropped days, unknown weeks and awkward episodes.

    D stops reporting long before the switch, C's only episode blocks every placebo,
    and some weekly values are NaN or null, which the reference treats as missing.
    """
    daily = _daily({"A": lambda d: 20.0 if d < STEP else 10.0,
                    "B": lambda d: 10.0 if d < STEP else 20.0,
                    "C": lambda d: 15.0, "D": lambda d: 8.0}, seed=1)
    daily = daily.filter((pl.col("chokepoint_name") != "D")
                         | (pl.col("transit_date") < STEP - timedelta(weeks=20)))
    dropped = [17, 2_000, 4_500]  # three single days -> three part weeks
    daily = daily.with_row_index().filter(~pl.col("index").is_in(dropped)).drop("index")
    weekly = weekly_transits(daily).with_columns(
        pl.when((pl.col("chokepoint") == "A")
                & pl.col("week_start").is_in([FIRST + timedelta(weeks=k) for k in (30, 31, 90)]))
        .then(math.nan)
        .when((pl.col("chokepoint") == "B") & (pl.col("week_start") == FIRST + timedelta(weeks=45)))
        .then(None)
        .otherwise(pl.col("transits"))
        .alias("transits")
    )
    episodes = [
        Episode("x", "switch", STEP, ("A",), ("B", "D")),
        Episode("y", "switch, one alternative", STEP, ("A",), ("B",)),
        Episode("short", "6 weeks before the end", _monday(END - timedelta(weeks=6)), ("A",),
                ("B",)),
        Episode("long", "blocks every placebo", FIRST + timedelta(weeks=20), ("C",), end=END),
        Episode("early", "before the data", FIRST - timedelta(weeks=3), ("B",)),
        Episode("late", "after the data", END + timedelta(days=10), ("A",)),
    ]
    return weekly, episodes, measure(weekly, episodes)


def test_weekly_transits_sql_matches_reference(spark: Any) -> None:
    stamp = datetime(2026, 1, 1)
    daily = (_daily({"A": lambda d: 20.0, "B": lambda d: 10.0})
             .filter(pl.col("transit_date") != FIRST + timedelta(days=100))
             .with_columns(pl.lit(stamp).alias("ingested_at")))
    fixed = daily.head(1).with_columns(pl.lit(99, dtype=pl.Int64).alias("n_container"),
                                       pl.lit(stamp + timedelta(days=1)).alias("ingested_at"))
    # Newest copy first: Spark must pick it by ingested_at, not by row order.
    _register(spark, pl.concat([fixed, daily]), "t_daily")
    want = weekly_transits(pl.concat([daily, fixed]).drop("ingested_at"))

    got = rss.weekly_transits_sql(spark, "t_daily")

    assert got.dtypes == [("week_start", "date"), ("chokepoint", "string"),
                          ("ship_type", "string"), ("transits", "double")]
    n, _ = rss.assert_frames_match(got, want, ["chokepoint", "ship_type", "week_start"])
    assert n == len(want) == 2 * 6 * 259  # 260 full weeks less the part one
    first = want.filter((pl.col("chokepoint") == "A") & (pl.col("ship_type") == "container")
                        & (pl.col("week_start") == FIRST))
    assert math.isclose(first["transits"][0], (99 + daily["n_container"][1:7].sum()) / 7)


def test_measure_sql_matches_reference_on_a_route_switch(spark: Any) -> None:
    daily = _daily({"A": lambda d: 20.0 if d < STEP else 10.0,
                    "B": lambda d: 10.0 if d < STEP else 20.0})
    weekly = weekly_transits(daily)
    episodes = [Episode("x", "test", STEP, ("A",), ("B",))]
    _register(spark, weekly, "t_weekly")
    want = measure(weekly, episodes)
    assert want["half_weeks"].drop_nulls().len() > 0

    n, _ = rss.assert_frames_match(rss.measure_sql(spark, "t_weekly", episodes), want,
                                   MEASURE_KEYS)

    assert n == 2 * 6


def test_measure_sql_matches_reference_with_gaps_and_short_episode(
        spark: Any, gappy: tuple[pl.DataFrame, list[Episode], pl.DataFrame]) -> None:
    weekly, episodes, want = gappy
    rows = {(r["episode"], r["chokepoint"], r["ship_type"]): r for r in want.iter_rows(named=True)}
    # The cases this test exists for, so a change to the data can't quietly drop them.
    assert math.isnan(rows[("long", "C", "container")]["noise"])
    assert rows[("long", "C", "container")]["placebos"] == 0
    assert rows[("x", "D", "container")]["weeks_seen"] == 0
    assert rows[("early", "B", "container")]["weeks_seen"] == 0
    assert 0 < rows[("short", "A", "container")]["weeks_seen"] <= 6
    assert not math.isnan(rows[("late", "A", "container")]["before"])
    assert rows[("x", "A", "container")]["half_weeks"] is not None
    _register(spark, weekly, "t_weekly")

    n, _ = rss.assert_frames_match(rss.measure_sql(spark, "t_weekly", episodes), want,
                                   MEASURE_KEYS)

    assert n == len(want)


def test_transfers_sql_matches_reference(
        spark: Any, gappy: tuple[pl.DataFrame, list[Episode], pl.DataFrame]) -> None:
    weekly, episodes, measured = gappy
    want = transfers(measured, episodes)
    rows = {(r["episode"], r["ship_type"]): r for r in want.iter_rows(named=True)}
    assert abs(rows[("y", "container")]["ratio"] - 1) < 0.1
    assert math.isnan(rows[("x", "container")]["ratio"])  # D's unknown change spreads
    _register(spark, weekly, "t_weekly")
    rss.measure_sql(spark, "t_weekly", episodes).createOrReplaceTempView("t_measured")
    _register(spark, measured.select("episode", "chokepoint", "ship_type", "change", "noise"),
              "t_measured_ref")

    for view in ("t_measured", "t_measured_ref"):
        n, _ = rss.assert_frames_match(rss.transfers_sql(spark, view, episodes), want,
                                       ["episode", "ship_type"])
        assert n == len(want)


def test_prefixes_keep_two_live_results_apart(spark: Any) -> None:
    views = ("daily_latest", "weekly_wide", "episodes", "bounds", "grid", "baseline", "change",
             "placebo_starts", "noise", "method", "paths", "path_weeks", "episode_stats",
             "episode_noise", "transfer_sides", "transfer_input", "transfer_pairs")
    for v in views:
        spark.catalog.dropTempView(f"rs_{v}")  # so a leftover default name fails
    stamp = datetime(2026, 1, 1)
    runs = {"one_": (2, Episode("first", "first", FIRST + timedelta(weeks=70), ("A",), ("B",))),
            "two_": (3, Episode("second", "second", FIRST + timedelta(weeks=90), ("B",), ("A",)))}
    for p, (years, ep) in runs.items():
        daily = (_daily({"A": lambda d: 20.0, "B": lambda d: 10.0}, days=years * 365)
                 .with_columns(pl.lit(stamp).alias("ingested_at")))
        _register(spark, daily, f"{p}daily")
        rss.weekly_transits_sql(spark, f"{p}daily", prefix=p).createOrReplaceTempView(f"{p}weekly")
        rss.measure_sql(spark, f"{p}weekly", [ep], prefix=p).createOrReplaceTempView(f"{p}measured")
        rss.transfers_sql(spark, f"{p}measured", [ep], prefix=p)

    assert not [v for v in views if spark.catalog.dropTempView(f"rs_{v}")]
    for p, (years, ep) in runs.items():
        for v in views:
            spark.table(f"{p}{v}")  # raises if the view is missing
        assert spark.sql(f"SELECT n_weeks FROM {p}bounds").first()[0] == years * 365 // 7
        for view in ("episodes", "transfer_sides"):
            names = spark.sql(f"SELECT DISTINCT episode FROM {p}{view}").collect()
            assert [r[0] for r in names] == [ep.name]


def test_assert_frames_match_rejects_a_number_against_nan(spark: Any) -> None:
    want = pl.DataFrame({"k": ["a", "b"], "v": [1.0, math.nan], "n": [1, None]})
    same = spark.createDataFrame([("a", 1.0, 1), ("b", None, None)], "k STRING, v DOUBLE, n BIGINT")
    assert rss.assert_frames_match(same, want, ["k"]) == (2, 0.0)
    for bad in ([("a", 1.0, 1), ("b", 2.0, None)], [("a", 1.0, 1), ("b", None, 0)],
                [("a", 1.0 + 1e-6, 1), ("b", None, None)]):
        df = spark.createDataFrame(bad, "k STRING, v DOUBLE, n BIGINT")
        with pytest.raises(AssertionError):
            rss.assert_frames_match(df, want, ["k"])


def test_assert_frames_match_reads_a_float_flag_as_a_bool(spark: Any) -> None:
    # polars 1.x stores the reference's numpy bools (``settled``) as Float64 1.0 / 0.0.
    want = pl.DataFrame({"k": ["a", "b"], "s": [1.0, 0.0]})
    same = spark.createDataFrame([("a", True), ("b", False)], "k STRING, s BOOLEAN")
    assert rss.assert_frames_match(same, want, ["k"]) == (2, 0.0)
    for bad, ref in (([("a", False), ("b", False)], [1.0, 0.0]),
                     ([("a", True), ("b", True)], [1.0, 0.5])):
        df = spark.createDataFrame(bad, "k STRING, s BOOLEAN")
        with pytest.raises(AssertionError):
            rss.assert_frames_match(df, pl.DataFrame({"k": ["a", "b"], "s": ref}), ["k"])
    ints = spark.createDataFrame([("a", 1), ("b", 0)], "k STRING, s BIGINT")
    with pytest.raises(AssertionError):
        rss.assert_frames_match(ints, want, ["k"])
