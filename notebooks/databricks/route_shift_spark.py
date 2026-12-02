"""Spark SQL rebuild of ``src.ml.route_shift.episodes``: weekly transits, ``measure``, ``transfers``.

Each step is a temp view (``rs_*``) built by one SQL statement, so the notebook can show
and query any of them. ``assert_frames_match`` checks a result against the polars reference.

Unknown values are NULL in every view, never NaN: Spark sorts NaN above every number and
counts NaN = NaN as true, so ``noise > 0`` or ``ABS(z) >= 2`` would pass on NaN where numpy
fails them. NaN in an input is turned into NULL as it is read.

The views are replaced on every call with the same ``prefix`` (default ``rs_``), so read
or save a returned DataFrame before calling the same function again, or give each call
its own prefix to keep both results live.
"""
from __future__ import annotations

import math
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from src.ml.route_shift.episodes import (
    AFTER_WEEKS,
    GAP_WEEKS,
    LATEST_WEEKS,
    PRE_WEEKS,
    SETTLED,
    SHIP_TYPES,
    SIGNIFICANT,
    YEAR,
    Episode,
)

if TYPE_CHECKING:
    import polars as pl
    from pyspark.sql import DataFrame, SparkSession

BACK = GAP_WEEKS + PRE_WEEKS
SETTLED_LO, SETTLED_HI = SETTLED[0], SETTLED[-1]
SHIP_TYPE_LIST = ", ".join(f"'{t}'" for t in SHIP_TYPES)


def _view(spark: SparkSession, name: str, sql: str) -> None:
    spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW {name} AS {sql}")


# -- Weekly transits -----------------------------------------------------------


def weekly_transits_sql(spark: SparkSession, daily_view: str,
                        prefix: str = "rs_") -> DataFrame:
    """``episodes.weekly_transits`` on a daily view that also has ``ingested_at``."""
    _view(spark, f"{prefix}daily_latest", f"""
        SELECT * FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY chokepoint_name, transit_date ORDER BY ingested_at DESC) AS copy
            FROM {daily_view}
        ) WHERE copy = 1
    """)
    means = ", ".join(f"AVG(CAST(n_{t} AS DOUBLE)) AS {t}" for t in SHIP_TYPES)
    _view(spark, f"{prefix}weekly_wide", f"""
        SELECT chokepoint, week_start, {means}
        FROM (
            SELECT *, chokepoint_name AS chokepoint,
                   CAST(date_trunc('WEEK', transit_date) AS DATE) AS week_start
            FROM {prefix}daily_latest
        )
        GROUP BY chokepoint, week_start
        HAVING COUNT(*) = 7
    """)
    pairs = ", ".join(f"'{t}', {t}" for t in SHIP_TYPES)
    return spark.sql(f"""
        SELECT week_start, chokepoint, ship_type, transits
        FROM {prefix}weekly_wide
        LATERAL VIEW stack({len(SHIP_TYPES)}, {pairs}) s AS ship_type, transits
    """)


# -- measure -------------------------------------------------------------------


def _episodes_view(spark: SparkSession, episodes: Sequence[Episode], prefix: str) -> None:
    rows = []
    for e in episodes:
        lo, hi = e.affected()
        for cp in dict.fromkeys(e.chokepoints()):
            rows.append((e.name, e.start, cp, "route" if cp in e.route else "alternative", lo, hi))
    schema = "episode STRING, start DATE, chokepoint STRING, role STRING, lo DATE, hi DATE"
    spark.createDataFrame(rows, schema).createOrReplaceTempView(f"{prefix}episodes")


def measure_sql(spark: SparkSession, weekly_view: str, episodes: Sequence[Episode],
                prefix: str = "rs_") -> DataFrame:
    """``episodes.measure`` on a ``week_start, chokepoint, ship_type, transits`` view."""
    _episodes_view(spark, episodes, prefix)
    _view(spark, f"{prefix}bounds", f"""
        SELECT MIN(week_start) AS first_week,
               CAST(datediff(MAX(week_start), MIN(week_start)) / 7 AS INT) + 1 AS n_weeks
        FROM {weekly_view}
    """)
    # BACK empty weeks past the data, so an episode that starts just after it still
    # gets the baseline the reference gives it.
    _view(spark, f"{prefix}grid", f"""
        WITH series AS (SELECT DISTINCT chokepoint, ship_type FROM {weekly_view}),
             idx AS (SELECT explode(sequence(0, n_weeks - 1 + {BACK})) AS i, first_week
                     FROM {prefix}bounds)
        SELECT s.chokepoint, s.ship_type, idx.i, IF(isnan(w.transits), NULL, w.transits) AS x
        FROM series s
        CROSS JOIN idx
        LEFT JOIN {weekly_view} w
          ON w.chokepoint = s.chokepoint AND w.ship_type = s.ship_type
         AND w.week_start = date_add(idx.first_week, idx.i * 7)
    """)
    _view(spark, f"{prefix}baseline", f"""
        SELECT *, LAG(x, {YEAR}) OVER s AS x_prior, LAG(base, {YEAR}) OVER s AS base_prior
        FROM (
            SELECT chokepoint, ship_type, i, x,
                   CASE WHEN COUNT(x) OVER w >= {PRE_WEEKS // 2} THEN AVG(x) OVER w END AS base
            FROM {prefix}grid
            WINDOW w AS (PARTITION BY chokepoint, ship_type ORDER BY i
                         ROWS BETWEEN {BACK} PRECEDING AND {GAP_WEEKS + 1} PRECEDING)
        )
        WINDOW s AS (PARTITION BY chokepoint, ship_type ORDER BY i)
    """)
    _view(spark, f"{prefix}change", f"""
        SELECT b.chokepoint, b.ship_type, b.i, o.o,
               a.x - b.base AS change_raw,
               a.x - b.base - (a.x_prior - b.base_prior) AS change_seasonal
        FROM {prefix}baseline b
        CROSS JOIN (SELECT explode(sequence(0, {AFTER_WEEKS})) AS o) o
        LEFT JOIN {prefix}baseline a
          ON a.chokepoint = b.chokepoint AND a.ship_type = b.ship_type AND a.i = b.i + o.o
    """)
    _view(spark, f"{prefix}placebo_starts", f"""
        WITH starts AS (
            SELECT g.chokepoint, m.seasonal, g.i,
                   date_add(b.first_week, (g.i - m.back) * 7) AS lo,
                   date_add(b.first_week, (g.i + {AFTER_WEEKS}) * 7) AS hi
            FROM (SELECT DISTINCT chokepoint, i FROM {prefix}grid) g
            CROSS JOIN {prefix}bounds b
            CROSS JOIN (SELECT false AS seasonal, {BACK} AS back
                        UNION ALL SELECT true, {BACK + YEAR}) m
            WHERE g.i BETWEEN m.back AND b.n_weeks - 1 - {AFTER_WEEKS}
        )
        SELECT s.chokepoint, s.seasonal, s.i
        FROM starts s
        LEFT ANTI JOIN {prefix}episodes e
          ON e.chokepoint = s.chokepoint AND s.hi >= e.lo AND s.lo <= e.hi
    """)
    _view(spark, f"{prefix}noise", f"""
        WITH per_start AS (
            SELECT chokepoint, ship_type, seasonal, i,
                   CASE WHEN COUNT(change) >= {max(1, len(SETTLED) // 2)}
                        THEN AVG(change) END AS m
            FROM (
                SELECT p.chokepoint, c.ship_type, p.seasonal, p.i,
                       IF(p.seasonal, c.change_seasonal, c.change_raw) AS change
                FROM {prefix}placebo_starts p
                JOIN {prefix}change c ON c.chokepoint = p.chokepoint AND c.i = p.i
                WHERE c.o BETWEEN {SETTLED_LO} AND {SETTLED_HI}
            )
            GROUP BY chokepoint, ship_type, seasonal, i
        )
        SELECT chokepoint, ship_type, seasonal, SQRT(AVG(m * m)) AS noise
        FROM per_start
        GROUP BY chokepoint, ship_type, seasonal
    """)
    _view(spark, f"{prefix}method", f"""
        SELECT s.chokepoint, s.ship_type,
               CASE WHEN ns.noise IS NULL THEN false
                    WHEN nr.noise IS NULL THEN true
                    ELSE ns.noise < nr.noise END AS seasonal
        FROM (SELECT DISTINCT chokepoint, ship_type FROM {prefix}grid) s
        LEFT JOIN {prefix}noise nr
          ON nr.chokepoint = s.chokepoint AND nr.ship_type = s.ship_type AND NOT nr.seasonal
        LEFT JOIN {prefix}noise ns
          ON ns.chokepoint = s.chokepoint AND ns.ship_type = s.ship_type AND ns.seasonal
    """)
    _view(spark, f"{prefix}paths", f"""
        WITH ep AS (
            SELECT e.episode, e.chokepoint, e.role, m.ship_type, m.seasonal,
                   CAST(floor(datediff(e.start, b.first_week) / 7) AS INT) AS i
            FROM {prefix}episodes e
            CROSS JOIN {prefix}bounds b
            JOIN {prefix}method m ON m.chokepoint = e.chokepoint
        ),
        walk AS (
            SELECT ep.*, o.o, IF(ep.seasonal, c.change_seasonal, c.change_raw) AS path
            FROM ep
            CROSS JOIN (SELECT explode(sequence(0, {AFTER_WEEKS})) AS o) o
            LEFT JOIN {prefix}change c
              ON c.chokepoint = ep.chokepoint AND c.ship_type = ep.ship_type
             AND c.i = ep.i AND c.o = o.o
        )
        SELECT *,
               COALESCE(MAX(IF(path IS NULL, NULL, o))
                        OVER (PARTITION BY episode, chokepoint, ship_type), -1) + 1 AS weeks_seen,
               AVG(path) OVER (PARTITION BY episode, chokepoint, ship_type ORDER BY o
                               ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS smooth
        FROM walk
    """)
    _view(spark, f"{prefix}path_weeks", f"""
        SELECT *,
               CASE WHEN COUNT(in_weeks) OVER e >= GREATEST(1, (w_hi - w_lo + 1) DIV 2)
                    THEN AVG(in_weeks) OVER e END AS change
        FROM (
            SELECT *, IF(o BETWEEN w_lo AND w_hi, path, NULL) AS in_weeks
            FROM (
                SELECT *, weeks_seen > {SETTLED_LO} AS settled,
                       CASE WHEN weeks_seen > {SETTLED_LO} THEN {SETTLED_LO}
                            ELSE GREATEST(0, weeks_seen - {LATEST_WEEKS}) END AS w_lo,
                       CASE WHEN weeks_seen > {SETTLED_LO} THEN {SETTLED_HI}
                            ELSE weeks_seen - 1 END AS w_hi
                FROM {prefix}paths
            )
        )
        WINDOW e AS (PARTITION BY episode, chokepoint, ship_type)
    """)
    _view(spark, f"{prefix}episode_stats", f"""
        SELECT episode, chokepoint, role, ship_type, seasonal, i, weeks_seen, settled,
               w_lo, w_hi, change,
               MIN(IF(SIGNUM(change) * smooth >= 0.5 * ABS(change), o, NULL)) AS half_at,
               MIN(IF(SIGNUM(change) * smooth >= 0.9 * ABS(change), o, NULL)) AS most_at
        FROM {prefix}path_weeks
        GROUP BY episode, chokepoint, role, ship_type, seasonal, i, weeks_seen, settled,
                 w_lo, w_hi, change
    """)
    _view(spark, f"{prefix}episode_noise", f"""
        WITH per_start AS (
            SELECT episode, chokepoint, ship_type, i,
                   CASE WHEN COUNT(change) >= GREATEST(1, (w_hi - w_lo + 1) DIV 2)
                        THEN AVG(change) END AS m
            FROM (
                SELECT s.episode, s.chokepoint, s.ship_type, p.i, s.w_lo, s.w_hi,
                       IF(s.seasonal, c.change_seasonal, c.change_raw) AS change
                FROM {prefix}episode_stats s
                JOIN {prefix}placebo_starts p
                  ON p.chokepoint = s.chokepoint AND p.seasonal = s.seasonal
                JOIN {prefix}change c
                  ON c.chokepoint = s.chokepoint AND c.ship_type = s.ship_type AND c.i = p.i
                 AND c.o BETWEEN s.w_lo AND s.w_hi
            )
            GROUP BY episode, chokepoint, ship_type, i, w_lo, w_hi
        )
        SELECT episode, chokepoint, ship_type, SQRT(AVG(m * m)) AS noise
        FROM per_start
        GROUP BY episode, chokepoint, ship_type
    """)
    return spark.sql(f"""
        WITH placebos AS (
            SELECT chokepoint, seasonal, COUNT(*) AS placebos
            FROM {prefix}placebo_starts
            GROUP BY chokepoint, seasonal
        ),
        scored AS (
            SELECT s.*, n.noise, CASE WHEN n.noise > 0 THEN s.change / n.noise END AS z
            FROM {prefix}episode_stats s
            LEFT JOIN {prefix}episode_noise n
              ON n.episode = s.episode AND n.chokepoint = s.chokepoint
             AND n.ship_type = s.ship_type
        )
        SELECT s.episode, s.chokepoint, s.role, s.ship_type, s.weeks_seen, s.settled,
               b.base AS before, s.change, s.noise, s.z,
               CASE WHEN s.seasonal THEN 'seasonal' ELSE 'raw' END AS method,
               COALESCE(pc.placebos, 0) AS placebos,
               CASE WHEN ABS(s.z) >= {SIGNIFICANT} THEN s.half_at END AS half_weeks,
               CASE WHEN ABS(s.z) >= {SIGNIFICANT} THEN s.most_at END AS most_weeks
        FROM scored s
        LEFT JOIN {prefix}baseline b
          ON b.chokepoint = s.chokepoint AND b.ship_type = s.ship_type AND b.i = s.i
        LEFT JOIN placebos pc ON pc.chokepoint = s.chokepoint AND pc.seasonal = s.seasonal
    """)


# -- transfers -----------------------------------------------------------------


def transfers_sql(spark: SparkSession, measured_view: str, episodes: Sequence[Episode],
                  prefix: str = "rs_") -> DataFrame:
    """``episodes.transfers`` on a view with ``episode, chokepoint, ship_type, change, noise``."""
    rows = [(e.name, e.route[0], "route") for e in episodes if e.alternatives]
    rows += [(e.name, cp, "alternative") for e in episodes for cp in dict.fromkeys(e.alternatives)]
    spark.createDataFrame(rows, "episode STRING, chokepoint STRING, side STRING") \
        .createOrReplaceTempView(f"{prefix}transfer_sides")
    _view(spark, f"{prefix}transfer_input", f"""
        SELECT episode, chokepoint, ship_type,
               IF(isnan(change), NULL, change) AS change, IF(isnan(noise), NULL, noise) AS noise
        FROM {measured_view}
        WHERE ship_type IN ({SHIP_TYPE_LIST})
    """)
    # A sum over the alternatives is unknown if any part is, as in the reference.
    _view(spark, f"{prefix}transfer_pairs", f"""
        WITH lost AS (
            SELECT r.episode, m.ship_type, m.change AS b, m.noise AS nb
            FROM {prefix}transfer_sides r
            JOIN {prefix}transfer_input m ON m.episode = r.episode AND m.chokepoint = r.chokepoint
            WHERE r.side = 'route'
        ),
        gained AS (
            SELECT r.episode, m.ship_type,
                   CASE WHEN COUNT(m.change) = COUNT(*) THEN SUM(m.change) END AS a,
                   CASE WHEN COUNT(m.noise) = COUNT(*) THEN SQRT(SUM(m.noise * m.noise)) END AS na
            FROM {prefix}transfer_sides r
            JOIN {prefix}transfer_input m ON m.episode = r.episode AND m.chokepoint = r.chokepoint
            WHERE r.side = 'alternative'
            GROUP BY r.episode, m.ship_type
        )
        SELECT l.episode, l.ship_type, l.b, l.nb, g.a, g.na,
               ABS(l.b) >= {SIGNIFICANT} * l.nb AS is_real
        FROM lost l
        JOIN gained g ON g.episode = l.episode AND g.ship_type = l.ship_type
    """)
    return spark.sql(f"""
        SELECT episode, ship_type, b AS route_change, a AS alt_change, ratio,
               CASE WHEN is_real
                    THEN SQRT(na * na + (ratio * nb) * (ratio * nb)) / ABS(b) END AS ratio_noise
        FROM (SELECT *, CASE WHEN is_real THEN -a / b END AS ratio FROM {prefix}transfer_pairs)
    """)


# -- Comparison ----------------------------------------------------------------


def _missing(v: object) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def assert_frames_match(spark_df: DataFrame, polars_df: pl.DataFrame, keys: Sequence[str],
                        tol: float = 1e-9) -> tuple[int, float]:
    """Raise AssertionError unless both frames hold the same rows; return (rows, max abs diff).

    Rows are matched on ``keys``. NaN and None count as the same unknown value. Floats
    may differ by ``tol``; a bool matches a float that is exactly 1.0 or 0.0; every
    other value must match exactly, type included.
    """
    got_cols, want_cols = set(spark_df.columns), set(polars_df.columns)
    if got_cols != want_cols:
        raise AssertionError(f"columns differ: spark only {sorted(got_cols - want_cols)}, "
                             f"reference only {sorted(want_cols - got_cols)}")

    def by_key(rows: list[dict[str, Any]], side: str) -> dict[tuple[Any, ...], dict[str, Any]]:
        out = {tuple(r[k] for k in keys): r for r in rows}
        if len(out) != len(rows):
            raise AssertionError(f"{side} has duplicate keys {list(keys)}")
        return out

    got = by_key([r.asDict() for r in spark_df.collect()], "spark")
    want = by_key(list(polars_df.iter_rows(named=True)), "reference")
    if got.keys() != want.keys():
        raise AssertionError(f"keys differ: spark only {sorted(got.keys() - want.keys())[:5]}, "
                             f"reference only {sorted(want.keys() - got.keys())[:5]}")
    worst, bad = 0.0, []
    for key in sorted(want):
        for col in polars_df.columns:
            a, b = got[key][col], want[key][col]
            if _missing(a) and _missing(b):
                continue
            if isinstance(a, float) and isinstance(b, float) and not (_missing(a) or _missing(b)):
                worst = max(worst, abs(a - b))
                ok = abs(a - b) <= tol
            elif {type(a), type(b)} == {bool, float}:
                # polars 1.x stores numpy bools (the reference's ``settled``) as 1.0 / 0.0.
                flag = a if isinstance(a, float) else b
                ok = flag in (0.0, 1.0) and bool(a) == bool(b)
            else:
                ok = type(a) is type(b) and a == b
            if not ok:
                bad.append(f"{key} {col}: spark {a!r}, reference {b!r}")
    if bad:
        raise AssertionError(f"{len(bad)} values differ:\n" + "\n".join(bad[:20]))
    return len(want), worst
