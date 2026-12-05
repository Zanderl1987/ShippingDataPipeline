from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import numpy as np

from src.ml.route_shift.episodes import Episode

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "notebooks" / "databricks"))

import flag_eval as fe

START = date(2022, 1, 3)
EP = Episode("ep", "Episode", START, ("A",), ("B",), end=START)
OTHER = Episode("other", "Other", date(2020, 1, 6), ("C",))
LO, HI = EP.affected()


def _weeks(n: int, first: date = START - timedelta(weeks=10)) -> list[date]:
    return [first + timedelta(weeks=i) for i in range(n)]


def test_lower_band_matches_quantile():
    x = np.arange(1, 1001, dtype=float)
    assert fe.lower_band(x) == np.quantile(x, 0.025)


def test_lower_band_ignores_nan():
    x = np.append(np.arange(1, 101, dtype=float), [np.nan] * 50)
    assert fe.lower_band(x) == np.quantile(np.arange(1, 101), 0.025)


def test_event_windows_named_only():
    w = fe.event_windows([EP, OTHER], ["ep"])
    assert w == {"A": [(LO, HI)], "B": [(LO, HI)]}


def test_outside_windows_boundaries_and_unlisted():
    w = fe.event_windows([EP], ["ep"])
    weeks = [LO - timedelta(days=1), LO, HI, HI + timedelta(days=1), LO, LO]
    cps = ["A", "A", "A", "A", "Z", "B"]
    out = fe.outside_windows(cps, weeks, w)
    assert out.tolist() == [True, False, False, True, True, False]


def test_false_flag_rate():
    outside = np.array([True] * 8 + [False] * 2)
    flagged = np.array([True, True] + [False] * 6 + [True, True])
    assert fe.false_flag_rate(flagged, outside) == (0.25, 2, 8)


def test_false_flag_rate_no_outside():
    rate, k, n = fe.false_flag_rate(np.array([True]), np.array([False]))
    assert np.isnan(rate) and (k, n) == (0, 0)


def test_first_flags():
    weeks = _weeks(20)
    n = len(weeks)
    cps = ["A"] * n + ["B"] * n
    flagged = np.zeros(2 * n, dtype=bool)
    flagged[weeks.index(START - timedelta(weeks=3))] = True
    flagged[weeks.index(START + timedelta(weeks=2))] = True
    rows = fe.first_flags(cps * 1, weeks * 2, flagged, [OTHER, EP], ["ep"])
    assert [(r["episode"], r["chokepoint"]) for r in rows] == [("ep", "A"), ("ep", "B")]
    assert rows[0]["first_flag"] == START - timedelta(weeks=3)
    assert rows[0]["weeks_after_start"] == -3
    assert rows[0]["start"] == START
    assert rows[1]["first_flag"] is None and rows[1]["weeks_after_start"] is None


def test_first_flags_after_start_and_outside_ignored():
    weeks = _weeks(20)
    flagged = np.zeros(20, dtype=bool)
    flagged[0] = True
    flagged[weeks.index(START + timedelta(weeks=2))] = True
    rows = fe.first_flags(["A"] * 20, weeks, flagged, [EP], ["ep"])
    assert rows[0]["weeks_after_start"] == 2
    assert rows[1]["chokepoint"] == "B" and rows[1]["first_flag"] is None
