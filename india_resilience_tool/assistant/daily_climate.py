"""Validate bounded daily climate requests and execute reviewed time-series operations.

The model proposes a typed ``DailyRequest`` (CHG-1015); code checks it against the daily
inventory and either builds a ``DailyQuery`` or raises ``DailyRequestError`` with the reason.
"""

from __future__ import annotations

import calendar
from dataclasses import dataclass
from itertools import groupby
from typing import Optional

import numpy as np
import pandas as pd

from india_resilience_tool.assistant.data import Place
from india_resilience_tool.assistant.operations import ROLLING_YEARS, ModelSpread, OperationResult, model_spread
from india_resilience_tool.compute.daily_climate import MIN_VALID_AREA, DailyCondition, annual_statistics
from india_resilience_tool.data.daily_climate import DAILY_LABELS, DAILY_UNITS, DailyClimateReader, DailyProduct

_SCENARIO_NAMES = {"ssp245": "SSP2-4.5", "ssp585": "SSP5-8.5"}
_PROJECTION_WINDOWS = ((2041, 2060), (2081, 2100))
#: Comparators accepted from the model, mapped to the daily aggregator's symbols.
_COMPARATORS = {">": ">", "≥": ">=", ">=": ">=", "<": "<", "≤": "<=", "<=": "<="}
#: A dry day has less than 1 mm of rain: the ETCCDI convention, also used by the published Consecutive Dry Days
#: metric. Applied to a dry-spell request without a stated threshold and disclosed (user ruling, 2026-12-03).
DRY_DAY_MM = 1.0
DRY_DAY_NOTE = ("A dry day is a day with less than 1 mm of rain, the standard convention also used by the "
                "published Consecutive Dry Days indicator.")
DAILY_OPERATIONS = ("series", "trend", "variability", "crossing")
DAILY_STATISTICS = ("count", "spell", "total", "mean")
DAILY_SOURCES = ("projection", "observed")


class DailyRequestError(ValueError):
    """The requested daily operation needs a different selection or more evidence."""


@dataclass(frozen=True)
class DailyQuery:
    """One named district and a covered daily variable, period and analysis."""

    variable: str
    source_kind: str
    scenario: str | None
    first_year: int
    last_year: int
    months: tuple[int, ...]
    statistic: str
    operation: str
    daily_condition: DailyCondition | None = None
    crossing_condition: DailyCondition | None = None
    comparison_windows: tuple[tuple[int, int], ...] = ()
    compare_available_scenarios: bool = False
    #: The daily condition is the 1 mm dry-day convention, not a user-stated threshold (disclosed).
    dry_day_convention: bool = False


@dataclass(frozen=True)
class DailyRequest:
    """Daily-analysis fields proposed by the model, before validation.

    ``daily_comparator``/``daily_value`` define the daily condition (for counts and spells);
    ``annual_comparator``/``annual_value`` define the annual count for an onset question.
    Both must come from the user's words; the planner checks that before building.
    """

    variable: str
    source: str = "projection"
    scenario: Optional[str] = None
    first_year: Optional[int] = None
    last_year: Optional[int] = None
    months: tuple[int, ...] = ()
    statistic: str = "mean"
    operation: str = "series"
    daily_comparator: Optional[str] = None
    daily_value: Optional[float] = None
    annual_comparator: Optional[str] = None
    annual_value: Optional[float] = None
    windows: tuple[tuple[int, int], ...] = ()


def _condition(comparator: Optional[str], value: Optional[float], what: str) -> DailyCondition | None:
    if comparator is None and value is None:
        return None
    if comparator not in _COMPARATORS or value is None:
        raise DailyRequestError(f"State the {what} as a comparison and a number, such as more than 40")
    return DailyCondition(_COMPARATORS[comparator], float(value))


def build_daily_query(request: DailyRequest, reader: DailyClimateReader, place: Place) -> tuple[DailyQuery, DailyProduct]:
    """Check a proposed daily request against the inventory.

    Raises:
        DailyRequestError: with a user-facing reason when the request cannot be served.
    """
    variable = request.variable
    if variable not in DAILY_UNITS:
        raise DailyRequestError("Choose daily rainfall, or daily maximum, minimum or mean temperature")
    if request.source not in DAILY_SOURCES:
        raise DailyRequestError("Choose climate-model series or observations")
    if request.operation not in DAILY_OPERATIONS or request.statistic not in DAILY_STATISTICS:
        raise DailyRequestError("Choose a supported daily analysis: a series, trend, variability or onset")
    if variable != "pr" and request.statistic == "total":
        raise DailyRequestError("Use mean temperature for a period or specify a threshold for a day count")
    months = tuple(sorted(set(request.months))) or tuple(range(1, 13))
    if any(not 1 <= month <= 12 for month in months):
        raise DailyRequestError("Months must be between 1 and 12")
    daily = _condition(request.daily_comparator, request.daily_value, "daily threshold")
    crossing = _condition(request.annual_comparator, request.annual_value, "annual number of days")
    dry_day_convention = variable == "pr" and request.statistic == "spell" and daily is None
    if dry_day_convention:
        daily = DailyCondition("<", DRY_DAY_MM)
    if request.statistic in ("count", "spell") and daily is None:
        raise DailyRequestError("Specify the daily threshold that defines the count or spell")
    if daily is not None and request.statistic not in ("count", "spell"):
        raise DailyRequestError("Ask for a day count or spell to use a daily threshold")
    if request.operation == "crossing" and (crossing is None or request.statistic != "count"):
        raise DailyRequestError("An onset question needs a daily threshold and an annual number of days")
    if request.operation != "crossing" and crossing is not None:
        raise DailyRequestError("An annual number of days applies only to an onset question")
    if request.source == "observed" and request.scenario:
        raise DailyRequestError("Observations have no emissions scenario")
    if request.scenario not in (None, "historical", "ssp245", "ssp585"):
        raise DailyRequestError("Select one supported SSP scenario for the daily projections")
    historical_only = request.source == "projection" and request.scenario == "historical"
    scenario = None if historical_only else request.scenario
    available = [p for p in reader.products if p.level == "district" and p.variable == variable
                 and place.key in p.unit_keys and p.source_kind == request.source]
    selection = [p for p in available if request.source == "observed" or not scenario or p.scenario == scenario]
    if not selection:
        kind = "observed" if request.source == "observed" else "modeled"
        raise DailyRequestError(f"The pilot has no {kind} {DAILY_LABELS[variable]} series for {place.label}"
                                + (f" under {scenario.upper()}" if scenario else ""))
    product = next((p for p in selection if p.scenario == "ssp245"), selection[0])
    default_first = min(product.years)
    if product.historical_through is not None and request.operation != "crossing" and not historical_only:
        default_first = product.historical_through + 1
    first = request.first_year if request.first_year is not None else default_first
    last = request.last_year if request.last_year is not None else max(product.years)
    if historical_only:
        boundary = product.historical_through
        if boundary is None or last > boundary:
            raise DailyRequestError(f"No historical model series covers the requested period for "
                                    f"{place.label} and {DAILY_LABELS[variable]}")
        if request.first_year is None:
            first = min(product.years)
        if request.last_year is None:
            last = boundary
    if first > last or not 0 <= last - first <= 150:
        raise DailyRequestError("Select an ordered period spanning at most 151 years")
    if not set(product.years).intersection(range(first, last + 1)):
        raise DailyRequestError(f"The requested years fall outside the pilot series ({min(product.years)}–{max(product.years)})")
    windows = tuple(request.windows)
    if windows and (request.operation != "variability" or len(windows) != 2 or any(a > b for a, b in windows)):
        raise DailyRequestError("Compare variability across two ordered year ranges")
    return DailyQuery(variable, request.source, product.scenario if request.source == "projection" else None,
                      first, last, months, request.statistic, request.operation, daily, crossing, windows,
                      compare_available_scenarios=(request.operation == "crossing" and request.source == "projection"
                                                   and scenario is None and not historical_only),
                      dry_day_convention=dry_day_convention), product


def _safe_rows(frame: pd.DataFrame) -> list[dict]:
    return frame.astype(object).where(frame.notna(), None).to_dict(orient="records")


def _common_windows(annual: pd.DataFrame) -> tuple[tuple[int, int], ...]:
    common = annual.pivot(index="year", columns="model", values="value").dropna().index.tolist()
    runs = [[year for _, year in group] for _, group in groupby(enumerate(common), key=lambda item: item[1] - item[0])]
    longest = max(runs, key=len, default=[])
    half = len(longest) // 2
    return ((longest[0], longest[half - 1]), (longest[-half], longest[-1])) if half >= 2 else ()


def _describe_variability(annual: pd.DataFrame, query: DailyQuery, units: str) -> tuple[pd.DataFrame, str]:
    windows = query.comparison_windows or _common_windows(annual)
    if not windows:
        return pd.DataFrame(), "Too few complete comparable years to form two windows for variability."
    (a, b), (c, d) = windows
    if b >= c:
        raise DailyRequestError("Choose two non-overlapping windows in chronological order for variability")
    rows = []
    for model, group in annual.groupby("model", sort=False):
        earlier = group.loc[group.year.between(a, b), "value"].dropna()
        later = group.loc[group.year.between(c, d), "value"].dropna()
        rows.append({"model": model, "earlier start": a, "earlier end": b, "later start": c, "later end": d,
                     "earlier years": len(earlier), "later years": len(later),
                     "earlier mean": earlier.mean(), "later mean": later.mean(),
                     "earlier SD": earlier.std(ddof=1), "later SD": later.std(ddof=1)})
    result = pd.DataFrame(rows)
    finding = (f"Compared {a}–{b} with {c}–{d}. Standard deviation measures year-to-year spread. "
               "The comparison describes these windows and their available years.")
    if len(result) == 1:
        first = result.iloc[0]
        if pd.notna(first["earlier SD"]) and pd.notna(first["later SD"]):
            finding = (f"From {a}–{b} to {c}–{d}, the average changed from {first['earlier mean']:.1f} to "
                       f"{first['later mean']:.1f} {units} and the year-to-year standard deviation changed from "
                       f"{first['earlier SD']:.1f} to {first['later SD']:.1f} {units}, based on "
                       f"{first['earlier years']:g} and {first['later years']:g} complete years.")
            later_data = annual.loc[annual.year.between(c, d)].dropna(subset=["value"]).set_index("year").value
            if len(later_data) >= 3:
                year = (later_data - later_data.mean()).abs().idxmax()
                remaining = later_data.drop(index=year)
                finding += (f" The largest departure from the later mean was in {year} "
                            f"({later_data.loc[year]:.1f} {units}). "
                            f"With that year omitted as a sensitivity check, the later average is "
                            f"{remaining.mean():.1f} {units} and its standard deviation is {remaining.std():.1f} {units}.")
            finding += " A longer or repeated-window analysis would help assess whether the change persists."
    else:
        common = result.loc[result["earlier years"].eq(b - a + 1) & result["later years"].eq(d - c + 1)]
        variability = model_spread(common["later SD"] - common["earlier SD"])
        means = model_spread(common["later mean"] - common["earlier mean"])
        if variability is not None and means is not None:
            finding += (f" The modeled change in year-to-year standard deviation is "
                        f"{_spread_text(variability, units, len(result))}. The change in period mean is "
                        f"{_spread_text(means, units, len(result))}.")
    return result.round(2), finding


def _describe_crossing(annual: pd.DataFrame, condition: DailyCondition) -> tuple[pd.DataFrame, str]:
    """Per-model onset on a centred 20-year average labelled by its middle year (CHG-1047).

    Same method as published-metric crossings (``operations.threshold_crossing``): the year is
    the middle of the first qualifying window (``y-10`` to ``y+9``), summarised as the median and
    10-90% range across the models that reach it. No single-year onset is reported.
    """
    before, after = ROLLING_YEARS // 2, ROLLING_YEARS // 2 - 1
    rows = []
    for model, group in annual.groupby("model"):
        yearly = group.set_index("year").value.sort_index()
        centred = yearly.rolling(ROLLING_YEARS, min_periods=ROLLING_YEARS, center=True).mean()
        sustained = centred.index[condition.matches(centred)]
        middle = int(sustained[0]) if len(sustained) else None
        if middle is None:
            status = "No crossing in complete windows" if centred.notna().any() else "No complete window"
        elif pd.notna(centred.get(middle - 1, np.nan)):
            status = "Bracketed by prior complete window"
        elif centred.loc[centred.index < middle].notna().any():
            status = "Data gap before first qualifying window"
        else:
            status = "Already above in first complete window"
        rows.append({"model": model, "onset year (window middle)": middle,
                     "window": f"{middle - before}–{middle + after}" if middle is not None else None,
                     "onset evidence": status})
    evidence = pd.DataFrame(rows, dtype=object)
    if evidence.empty or (evidence["onset evidence"] == "No complete window").all():
        return evidence, (f"An onset needs at least {ROLLING_YEARS} consecutive complete years for a "
                          f"{ROLLING_YEARS}-year average. The selected range is shorter, so no onset year can be "
                          "given. Widen the range, or ask for the yearly counts instead.")
    reached = pd.to_numeric(evidence["onset year (window middle)"], errors="coerce").dropna()
    finding = (f"{len(reached)} of {len(rows)} series met the criterion on a centred {ROLLING_YEARS}-year average "
               "(the year shown is the middle of the window).")
    if len(reached):
        median, p10, p90 = (int(round(float(np.percentile(reached, q)))) for q in (50, 10, 90))
        finding += (f" Median onset around {median} (the {median - before}–{median + after} average); "
                    f"10-90% of these series between {p10} and {p90}.")
        bracketed = sum(row["onset evidence"] == "Bracketed by prior complete window" for row in rows)
        finding += f" {bracketed} had a preceding complete window below the cutoff."
        if bracketed < len(reached):
            finding += " For the other qualifying series, the onset could be earlier than the first window shown."
    return evidence, finding


def _window_means(annual: pd.DataFrame, first: int, last: int) -> pd.Series:
    """Compute one period mean per model with all requested years present."""
    groups = annual.loc[annual.year.between(first, last)].groupby("model").value
    return groups.mean().where(groups.count().eq(last - first + 1)).dropna()


def _spread_text(spread: ModelSpread, units: str, eligible: int) -> str:
    return (f"median {spread.median:.1f} {units} (model range {spread.low:.1f}–{spread.high:.1f}, "
            f"{spread.count} of {eligible} models)")


def _onset_context(annual: pd.DataFrame, query: DailyQuery, product: DailyProduct, *,
                   other_scenarios: list[tuple[DailyProduct, pd.DataFrame]]) -> str:
    """Describe the earliest supported historical window and future quantities."""
    boundary = product.historical_through
    years_with_data = annual.groupby("year").value.count().gt(0)
    complete_windows = years_with_data.rolling(ROLLING_YEARS, min_periods=ROLLING_YEARS).sum()
    prior = [int(end) for end in complete_windows.index[complete_windows.eq(ROLLING_YEARS)]
             if boundary is not None and end <= boundary]
    narrative = []
    for end in prior:
        means = _window_means(annual, end - ROLLING_YEARS + 1, end)
        spread = model_spread(means)
        if spread is None:
            continue
        count = int(query.crossing_condition.matches(means).sum())
        narrative.append(f"In the earliest complete historical simulation window ({end - ROLLING_YEARS + 1}–{end}), "
                         f"{count} of {len(means)} models already met the threshold. The modeled count was "
                         f"{_spread_text(spread, 'days/year', len(product.models))}.")
        if count:
            narrative.append("The first crossing is undated for models already above the threshold in their first complete window.")
        break
    for first, last in _PROJECTION_WINDOWS:
        if first < query.first_year or last > query.last_year or (boundary is not None and first <= boundary):
            continue
        sources = [(product, annual), *other_scenarios]
        available = [(source, means) for source, series in sources
                     if not (means := _window_means(series, first, last)).empty]
        if not available:
            continue
        common = set.intersection(*(set(means.index) for _, means in available))
        if not common:
            narrative.append(f"No complete model can be compared across scenarios for {first}–{last}.")
            continue
        for source, means in available:
            spread = model_spread(means.loc[means.index.isin(common)])
            name = _SCENARIO_NAMES.get(source.scenario, source.scenario.upper())
            narrative.append(f"For {first}–{last} under {name}, the projected count is "
                             f"{_spread_text(spread, 'days/year', len(source.models))}.")
        if len(available) > 1:
            narrative.append(f"The scenario summaries for {first}–{last} use the same {len(common)} models.")
    return "\n\n".join(narrative)


def execute_daily_query(
    reader: DailyClimateReader, product: DailyProduct, place: Place, query: DailyQuery,
) -> OperationResult:
    """Compute daily-derived statistics and keep the annual evidence for charts."""
    frame = reader.read(product, place.key, query.first_year, query.last_year)
    annual = annual_statistics(frame, models=product.models, start_year=query.first_year, end_year=query.last_year,
                               months=query.months, statistic=query.statistic, condition=query.daily_condition)
    label = DAILY_LABELS[query.variable]
    units = {"count": "days", "spell": "days", "total": "mm", "mean": DAILY_UNITS[query.variable]}[query.statistic]
    evidence = annual
    count = int(annual.value.notna().sum())
    finding = f"Computed {count} complete series-years."
    if count:
        spread = model_spread(_window_means(annual, query.first_year, query.last_year))
        if spread is not None:
            finding = (f"The modeled average annual {query.statistic} is "
                       f"{_spread_text(spread, units, len(product.models))}.")
            if query.statistic == "spell" and len(product.models) == 1:
                longest = annual.loc[annual.value.idxmax()]
                finding += f" The longest simulated spell was {longest.value:g} days in {longest.year:g}."
        else:
            finding = "No model has all years needed for a comparable period summary."
    if query.operation == "variability":
        summary, finding = _describe_variability(annual, query, units)
        if not summary.empty:
            evidence = summary
    elif query.operation == "trend":
        trends = []
        for model, group in annual.dropna(subset=["value"]).groupby("model"):
            slope = np.polyfit(group.year, group.value, 1)[0] * 10 if len(group) >= 2 else np.nan
            trends.append({"model": model, "available years": len(group), f"change ({units}/decade)": slope})
        if trends:
            evidence = pd.DataFrame(trends).round(2)
        finding = "The table reports the fitted descriptive change per decade for each series with at least two valid years."
        complete = pd.Series([row[f"change ({units}/decade)"] for row in trends
                              if row["available years"] == query.last_year - query.first_year + 1], dtype=float)
        spread = model_spread(complete)
        if spread is not None:
            finding += (f" For models with every selected year, the fitted change is "
                        f"{_spread_text(spread, f'{units}/decade', len(product.models))}.")
    elif query.operation == "crossing":
        evidence, finding = _describe_crossing(annual, query.crossing_condition)
        other_scenarios = []
        windows = [(first, last) for first, last in _PROJECTION_WINDOWS
                   if query.first_year <= first and last <= query.last_year]
        if query.compare_available_scenarios and windows:
            first, last = windows[0][0], windows[-1][1]
            for other in reader.products:
                if (other != product and other.scenario and other.source_kind == product.source_kind
                        and other.variable == query.variable and other.level == product.level
                        and other.source == product.source and place.key in other.unit_keys):
                    other_scenarios.append((other, annual_statistics(
                        reader.read(other, place.key, first, last), models=other.models, start_year=first,
                        end_year=last, months=query.months, statistic=query.statistic, condition=query.daily_condition,
                    )))
        context = _onset_context(annual, query, product, other_scenarios=other_scenarios)
        if context:
            finding = f"{context}\n\n{finding}"
    if count == 0:
        finding = "No complete year met the data coverage requirement for the selected months."
    months = ", ".join(calendar.month_abbr[n] for n in query.months) if len(query.months) < 12 else "all months"
    if query.daily_condition and query.statistic in ("count", "spell"):
        # Say what was counted first, so a misread variable is visible (T37: "nights" computed on the daily maximum).
        what = "days" if query.statistic == "count" else "the longest run of days"
        season = f", {months}" if len(query.months) < 12 else ""
        finding = (f"Counted: {what} with the {label} {query.daily_condition.comparator} "
                   f"{query.daily_condition.threshold:g} {DAILY_UNITS[query.variable]}{season}.\n\n{finding}")
    condition = (f" Daily condition {label} {query.daily_condition.comparator} {query.daily_condition.threshold:g} "
                 f"{DAILY_UNITS[query.variable]}." if query.daily_condition else "")
    if query.crossing_condition:
        condition += (f" Crossing condition annual count {query.crossing_condition.comparator} "
                      f"{query.crossing_condition.threshold:g} days.")
    scenario = f"future model projections under {_SCENARIO_NAMES.get(query.scenario, query.scenario.upper())}"
    boundary = product.historical_through
    if boundary is not None and query.first_year <= boundary:
        scenario = (f"historical model simulations through {boundary}, {scenario} thereafter"
                    if query.last_year > boundary else "historical model simulations")
    scope = (f"{place.label} district-area average · {product.source} · {scenario} · "
             f"{query.first_year}–{query.last_year} · {months}")
    cover = f"{count} of {len(annual)} requested series-years had complete coverage."
    notes = [f"Selection: {scope}.", "The result describes district-area averages on the source grid."]
    if query.dry_day_convention:
        notes.append(DRY_DAY_NOTE)
    if query.operation == "crossing":
        notes.append("The crossing table and annual chart use the selected scenario. Scenario summaries use complete "
                     "model windows, and their range describes the models' spread.")
    return OperationResult(
        "daily_climate", f"{label.title()} in {place.label} · {scenario}", list(evidence.columns), _safe_rows(evidence),
        f"Area-weighted district daily values, with at least {MIN_VALID_AREA:.0%} valid polygon area per day. "
        "Any threshold is applied after computing the district-average daily value. "
        f"Annual {query.statistic} over {months} requires all selected dates on each source calendar. "
        "Models are calculated individually and the annual evidence preserves missing years." + condition,
        coverage={"series_years_requested": len(annual), "series_years_complete": count},
        notes=notes,
        facts={"key_finding": finding, "coverage_text": cover, "scope": scope, "conditions": condition.strip(),
               "annual_rows": _safe_rows(annual), "units": units, "source_label": scenario},
    )
