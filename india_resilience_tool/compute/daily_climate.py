"""Area-average daily climate values and deterministic time-series reductions."""

from __future__ import annotations

import calendar
import operator
from dataclasses import dataclass

import numpy as np
import pandas as pd

COMPARATORS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le}
MIN_VALID_AREA = 0.95


def area_weighted_daily(
    values: np.ndarray, areas_m2: np.ndarray, polygon_area_m2: float,
) -> tuple[np.ndarray, np.ndarray]:
    """Reduce time-by-cell values and report the daily share of the full polygon observed."""
    values = np.asarray(values, dtype=float)
    areas = np.asarray(areas_m2, dtype=float)
    if (values.ndim != 2 or areas.shape != (values.shape[1],) or not np.isfinite(polygon_area_m2)
            or polygon_area_m2 <= 0 or not np.isfinite(areas).all() or (areas <= 0).any()):
        raise ValueError("Daily values and polygon overlap areas have incompatible shapes or invalid areas")
    valid = np.isfinite(values)
    weights = np.where(valid, areas, 0.0)
    area = weights.sum(axis=1)
    numerator = (np.where(valid, values, 0.0) * weights).sum(axis=1)
    means = np.divide(numerator, area, out=np.full(len(area), np.nan), where=area > 0)
    return means, np.minimum(1.0, area / polygon_area_m2)


@dataclass(frozen=True)
class DailyCondition:
    """Compare daily or annual values against an explicitly defined threshold."""

    comparator: str
    threshold: float

    def __post_init__(self) -> None:
        if self.comparator not in COMPARATORS or not np.isfinite(self.threshold):
            raise ValueError("A condition needs a finite threshold and a valid comparator")

    def matches(self, values: np.ndarray | pd.Series) -> np.ndarray | pd.Series:
        """Apply the comparison at the stored precision."""
        return COMPARATORS[self.comparator](values, self.threshold)


def _month_days(year: int, month: int, name: str) -> int:
    if name == "360_day":
        return 30
    if name in ("365_day", "noleap", "366_day", "all_leap", "julian"):
        if month == 2:
            return 28 + int(name in ("366_day", "all_leap") or name == "julian" and year % 4 == 0)
    elif name not in ("gregorian", "standard", "proleptic_gregorian"):
        raise ValueError(f"Unsupported daily calendar {name}")
    return calendar.monthrange(year, month)[1]


def _longest_spell(flags: np.ndarray) -> int:
    edges = np.flatnonzero(np.diff(np.r_[False, flags, False]))
    return int((edges[1::2] - edges[::2]).max(initial=0))


def annual_statistics(
    frame: pd.DataFrame, *, models: list[str], start_year: int, end_year: int,
    months: tuple[int, ...], statistic: str, condition: DailyCondition | None = None,
) -> pd.DataFrame:
    """Reduce each model and year separately, preserving gaps and ineligible years.

    Counts, totals, spells and means use complete requested periods. Every date
    must have a finite value covering at least 95% of its polygon. A year can
    contribute partially to the reported coverage, but its statistic is absent.
    Spells stop at gaps between selected months and at the calendar-year boundary.
    """
    if start_year > end_year or not months or any(month not in range(1, 13) for month in months):
        raise ValueError("Select an ordered year range and calendar months")
    if statistic not in ("mean", "total", "count", "spell") or (statistic in ("count", "spell") and condition is None):
        raise ValueError("Choose a supported aggregation and an explicit condition for counts and spells")
    dates = ["model", "year", "month", "day"]
    if frame.duplicated(dates).any():
        raise ValueError("Duplicate dates in the daily climate series")
    output = []
    for model in models:
        selected = frame.loc[frame["model"] == model]
        calendars = selected["calendar"].unique()
        if len(calendars) > 1:
            raise ValueError(f"Calendar changed across the daily series for {model}")
        name = str(calendars[0]) if len(calendars) else None
        by_year = {year: group.set_index(["month", "day"]) for year, group in selected.groupby("year")}
        for year in range(start_year, end_year + 1):
            period = by_year.get(year)
            value, valid_days, expected = np.nan, 0, None
            if name is not None:
                dates_in_year = [(month, day) for month in range(1, 13)
                                 for day in range(1, _month_days(year, month, name) + 1)]
                in_scope = np.array([month in months for month, _ in dates_in_year])
                expected = int(in_scope.sum())
                if period is not None:
                    if not period.index.isin(dates_in_year).all():
                        raise ValueError(f"Invalid daily date for {model} in {year}")
                    days = period.reindex(pd.MultiIndex.from_tuples(dates_in_year, names=["month", "day"]))
                    values = days["value"].to_numpy(dtype=float)
                    valid = in_scope & np.isfinite(values) & (days["valid_area_fraction"].to_numpy(dtype=float) >= MIN_VALID_AREA)
                    valid_days = int(valid.sum())
                    if valid_days == expected:
                        if statistic == "mean":
                            value = float(values[valid].mean())
                        elif statistic == "total":
                            value = float(values[valid].sum())
                        elif statistic == "count":
                            value = int(condition.matches(values[valid]).sum())
                        else:
                            value = _longest_spell(valid & condition.matches(values))
            output.append({"model": model, "year": year, "valid_days": valid_days,
                           "expected_days": expected, "value": value})
    return pd.DataFrame(output, columns=["model", "year", "valid_days", "expected_days", "value"])
