"""Scoring helpers for the chokepoint early-flag model (numpy + stdlib only)."""
from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from typing import TYPE_CHECKING

import numpy as np

if TYPE_CHECKING:
    from src.ml.route_shift.episodes import Episode


def lower_band(errors: np.ndarray, q: float = 0.025) -> float:
    return float(np.nanquantile(errors, q))


def event_windows(
    episodes: Sequence[Episode], names: Sequence[str]
) -> dict[str, list[tuple[date, date]]]:
    out: dict[str, list[tuple[date, date]]] = {}
    for ep in episodes:
        if ep.name in names:
            for cp in ep.chokepoints():
                out.setdefault(cp, []).append(ep.affected())
    return out


def outside_windows(
    chokepoints: Sequence[str],
    weeks: Sequence[date],
    windows: dict[str, list[tuple[date, date]]],
) -> np.ndarray:
    return np.array(
        [
            not any(lo <= w <= hi for lo, hi in windows.get(cp, ()))
            for cp, w in zip(chokepoints, weeks, strict=True)
        ],
        dtype=bool,
    )


def false_flag_rate(flagged: np.ndarray, outside: np.ndarray) -> tuple[float, int, int]:
    n = int(outside.sum())
    k = int((flagged & outside).sum())
    return (k / n if n else float("nan")), k, n


def first_flags(
    chokepoints: Sequence[str],
    weeks: Sequence[date],
    flagged: np.ndarray,
    episodes: Sequence[Episode],
    names: Sequence[str],
) -> list[dict]:
    rows = []
    for ep in episodes:
        if ep.name not in names:
            continue
        lo, hi = ep.affected()
        for cp in ep.chokepoints():
            hits = [
                w
                for c, w, f in zip(chokepoints, weeks, flagged, strict=True)
                if f and c == cp and lo <= w <= hi
            ]
            first = min(hits) if hits else None
            rows.append(
                {
                    "episode": ep.name,
                    "chokepoint": cp,
                    "start": ep.start,
                    "first_flag": first,
                    "weeks_after_start": (first - ep.start).days // 7 if first else None,
                }
            )
    return rows
