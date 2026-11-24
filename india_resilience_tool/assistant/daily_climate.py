"""Resolve bounded daily climate questions and execute reviewed time-series operations."""

from __future__ import annotations

import calendar
import re
from dataclasses import dataclass
from itertools import groupby

import numpy as np
import pandas as pd

from india_resilience_tool.assistant.context import places_named_in, stated_scenario
from india_resilience_tool.assistant.data import Place
from india_resilience_tool.assistant.operations import OperationResult
from india_resilience_tool.compute.daily_climate import MIN_VALID_AREA, DailyCondition, annual_statistics
from india_resilience_tool.data.daily_climate import DAILY_LABELS, DAILY_UNITS, DailyClimateReader, DailyProduct

_OPERATORS = {
    "above": ">", "over": ">", "greater than": ">", "more than": ">", ">": ">",
    "at or above": ">=", "at least": ">=", ">=": ">=", "≥": ">=",
    "below": "<", "under": "<", "less than": "<", "fewer than": "<", "<": "<",
    "at or below": "<=", "at most": "<=", "<=": "<=", "≤": "<=",
}
_COMPARISON = "|".join(sorted(_OPERATORS, key=len, reverse=True))
_THRESHOLD = re.compile(
    rf"(?P<op>{_COMPARISON})\s*(?P<number>[−-]?\d+(?:\.\d+)?)\s*"
    r"(?P<unit>°\s*c|degrees?\s+celsius|mm(?:\s*/\s*day)?)\b", re.IGNORECASE)
_ANNUAL_COUNT = re.compile(
    rf"(?P<op>{_COMPARISON})\s*(?P<number>\d+(?:\.\d+)?)\s+(?:\w+\s+)?(?:days|nights)\b", re.IGNORECASE)
_YEAR = re.compile(r"\b(?:19|20|21)\d{2}\b")
_WINDOW = re.compile(r"\b((?:19|20|21)\d{2})\s*(?:[–—-]|to|through)\s*((?:19|20|21)\d{2})\b", re.IGNORECASE)
_SCENARIO_TOKEN = re.compile(r"\bssp\s*(?:[1-5]\s*[-–]\s*\d(?:\.\d+)?|[1-5]\d{2})\b", re.IGNORECASE)
_VARIABILITY = re.compile(r"\b(?:erratic|variab\w*|standard deviation)\b", re.IGNORECASE)
_TREND = re.compile(r"\b(?:trends?|warmed|warming|changing)\b", re.IGNORECASE)
_SPELL = re.compile(r"\b(?:spells?|consecutive)\b", re.IGNORECASE)
_COUNT = re.compile(r"\b(?:count|how many|number of|days|nights)\b", re.IGNORECASE)
_OBSERVED = re.compile(r"\b(?:observ\w*|historical record|IMD)\b", re.IGNORECASE)
_PROJECTED = re.compile(r"\b(?:project\w*|will|likely|future|SSP)\b", re.IGNORECASE)
_MONTH_NAMES = {name.lower(): month for month, name in enumerate(calendar.month_name) if month}
_MONTH = re.compile(r"\b(" + "|".join(_MONTH_NAMES) + r")\b", re.IGNORECASE)
_VARIABLES = {
    "pr": re.compile(r"\b(?:rain\w*|precipitation|dry spell|wet spell)\b", re.IGNORECASE),
    "tasmin": re.compile(r"\b(?:tmin|(?:daily )?minimum temperature|warm nights?|hot nights?)\b", re.IGNORECASE),
    "tasmax": re.compile(r"\b(?:tmax|(?:daily )?maximum temperature)\b", re.IGNORECASE),
    "tas": re.compile(r"\b(?:mean|average) (?:air )?temperature\b", re.IGNORECASE),
}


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


def _condition(match: re.Match[str] | None) -> DailyCondition | None:
    if match is None:
        return None
    return DailyCondition(_OPERATORS[match["op"].lower()], float(match["number"].replace("−", "-")))


def _months(question: str) -> tuple[int, ...]:
    found = [match for match in _MONTH.finditer(question)
             if match[0].lower() != "may" or match[0] == "May"
             or re.search(r"\b(?:in|during|to|through|and|from)\s*$", question[:match.start()], re.IGNORECASE)]
    if found:
        values = [_MONTH_NAMES[match[0].lower()] for match in found]
        if len(found) == 2 and re.fullmatch(r"\s*(?:to|through|[–—-])\s*", question[found[0].end():found[1].start()]):
            first, last = values
            if last < first:
                raise DailyRequestError("Use a season within one calendar year for this pilot")
            return tuple(range(first, last + 1))
        return tuple(sorted(set(values)))
    text = question.lower()
    if re.search(r"\bpre[- ]monsoon\b", text):
        return (3, 4, 5)
    if re.search(r"\bpost[- ]monsoon\b", text):
        return (10, 11, 12)
    if "monsoon" not in text and re.search(r"\b(?:summer|spring|winter|autumn)\b", text):
        raise DailyRequestError("Specify the months for the season, such as March through May")
    return (6, 7, 8, 9) if "monsoon" in text else tuple(range(1, 13))


def resolve_daily_query(
    question: str, reader: DailyClimateReader, places: list[Place],
) -> tuple[DailyQuery, DailyProduct, Place] | None:
    """Resolve an explicit daily or historical-series question without changing other routes."""
    if not reader.products:
        return None
    question = question.translate(str.maketrans("–—‑−", "----"))
    if re.search(r"\b(?:rank|ranking|which districts|top \d+ districts)\b", question, re.IGNORECASE):
        return None
    thresholds = list(_THRESHOLD.finditer(question))
    threshold = thresholds[0] if thresholds else None
    explicit = [variable for variable, pattern in _VARIABLES.items() if pattern.search(question)]
    years = [int(match[0]) for match in _YEAR.finditer(question)]
    variability, trend, spell = _VARIABILITY.search(question), _TREND.search(question), _SPELL.search(question)
    requested_summary = (years and re.search(r"\b(?:totals?|average|mean|time series)\b", question, re.IGNORECASE))
    count = bool(threshold and _COUNT.search(question))
    if not (count or spell or variability or trend or requested_summary):
        return None
    if not explicit and threshold and "c" in threshold["unit"].lower():
        explicit = ["tasmin" if re.search(r"\bnights?\b", question, re.IGNORECASE) else "tasmax"]
    if not explicit and re.search(r"\btemperatures?\b", question, re.IGNORECASE):
        explicit = ["tas"]
    if not explicit:
        return None
    if len(explicit) != 1 or len(thresholds) > 1:
        raise DailyRequestError("Choose one daily variable and one daily threshold per analysis")
    variable = explicit[0]
    if variable != "pr" and re.search(r"\b(?:total temperature|sum of temperatures?)\b", question, re.IGNORECASE):
        raise DailyRequestError("Use mean temperature for a period or specify a threshold for a day count")
    if threshold and (threshold["unit"].lower().startswith("mm") != (variable == "pr")):
        raise DailyRequestError("Use a millimetre threshold for rainfall or a Celsius threshold for temperature")
    source = "observed" if _OBSERVED.search(question) else "projection" if _PROJECTED.search(question) else None
    scenario = stated_scenario(question.replace("–", "-"))
    explicit_scenarios = {re.sub(r"\W", "", word.lower()) for word in _SCENARIO_TOKEN.findall(question)}
    if (len(explicit_scenarios) > 1 or explicit_scenarios and scenario not in ("ssp245", "ssp585")
            or re.search(r"\brcp\s*\d", question, re.IGNORECASE)):
        raise DailyRequestError("Select one supported SSP scenario for the daily projections")
    if scenario == "historical":
        if source == "projection":
            raise DailyRequestError("This pilot provides IMD observations and future projections as separate series")
        scenario = None
    if scenario:
        if source == "observed":
            raise DailyRequestError("Observed series have no emissions scenario. Choose observations or projections")
        source = "projection"
    groups = places_named_in(re.sub(r"['’]s\b", "", question, flags=re.IGNORECASE), places)
    if len(groups) != 1 or len(groups[0]) != 1:
        raise DailyRequestError("Name one published pilot district, adding its state if the name is shared")
    place = groups[0][0]
    available = [p for p in reader.products if p.level == "district" and p.variable == variable and place.key in p.unit_keys]
    if source is None:
        last_observed = max((max(p.years) for p in available if p.source_kind == "observed"), default=0)
        source = "observed" if (years and max(years) <= last_observed or not years and variable == "pr") else "projection"
    selection = [p for p in available if p.source_kind == source and (not scenario or p.scenario == scenario)]
    if not selection:
        raise DailyRequestError(f"The pilot has no {source} {DAILY_LABELS[variable]} series for {place.label}"
                                + (f" under {scenario}" if scenario else ""))
    if len(selection) > 1:
        raise DailyRequestError("Choose an emissions scenario for the daily series")
    product = selection[0]
    crossing = bool(_ANNUAL_COUNT.search(question) and re.search(r"\b(?:when|start|first)\b", question, re.I) and count)
    default_first = min(product.years)
    if product.historical_through is not None and not crossing:
        default_first = product.historical_through + 1
    first, last = (min(years), max(years)) if years else (default_first, max(product.years))
    if not set(product.years).intersection(range(first, last + 1)):
        raise DailyRequestError(f"The requested years fall outside the pilot series ({min(product.years)}–{max(product.years)})")
    window_matches = tuple((int(a), int(b)) for a, b in _WINDOW.findall(question))
    if len(window_matches) > 1 and not variability:
        raise DailyRequestError("Select a single period for this analysis, or ask to compare variability across two windows")
    if len(window_matches) > 2 or any(a > b for a, b in window_matches):
        raise DailyRequestError("Select one or two ordered year ranges")
    if crossing:
        operation = "crossing"
    else:
        operation = "variability" if variability else "trend" if trend else "series"
    daily = _condition(threshold)
    if daily and not (count or spell):
        raise DailyRequestError("Ask for a day count or spell to use a daily threshold")
    if operation == "crossing" and spell:
        raise DailyRequestError("This pilot applies onset dates to annual day counts")
    if spell and daily is None:
        if variable == "pr" and "dry" in question.lower():
            daily = DailyCondition("<", 1.0)
        else:
            raise DailyRequestError("Specify the daily threshold that defines the spell")
    daily_average = re.search(r"\b(?:mean|average) daily (?:rain\w*|precipitation)\b", question, re.IGNORECASE)
    statistic = "spell" if spell else "count" if count else "total" if variable == "pr" and not daily_average else "mean"
    return DailyQuery(variable, source, product.scenario, first, last, _months(question), statistic, operation,
                      daily, _condition(_ANNUAL_COUNT.search(question)) if operation == "crossing" else None,
                      window_matches if len(window_matches) == 2 else ()), product, place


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
    return result.round(2), finding


def _describe_crossing(annual: pd.DataFrame, condition: DailyCondition) -> tuple[pd.DataFrame, str]:
    rows = []
    for model, group in annual.groupby("model"):
        yearly = group.set_index("year").value.sort_index()
        rolling = yearly.rolling(10, min_periods=10).mean()
        single = yearly.index[condition.matches(yearly)]
        sustained = rolling.index[condition.matches(rolling)]
        end = int(sustained[0]) if len(sustained) else None
        if end is None:
            status = "No crossing in complete windows" if rolling.notna().any() else "No complete window"
        elif pd.notna(rolling.get(end - 1, np.nan)):
            status = "Bracketed by prior complete window"
        elif rolling.loc[rolling.index < end].notna().any():
            status = "Data gap before first qualifying window"
        else:
            status = "Already above in first complete window"
        rows.append({"model": model, "first year": int(single[0]) if len(single) else None,
                     "first 10-year crossing": end, "onset evidence": status})
    evidence = pd.DataFrame(rows, dtype=object)
    reached = evidence["first 10-year crossing"].dropna()
    finding = f"{len(reached)} of {len(rows)} series met the criterion on a complete trailing 10-year average."
    if len(reached):
        start, end = min(reached), max(reached)
        years = str(start) if start == end else f"{start}–{end}"
        bracketed = sum(row["onset evidence"] == "Bracketed by prior complete window" for row in rows)
        finding += f" The first qualifying windows end in {years}. {bracketed} had a preceding complete window below the cutoff."
        if bracketed < len(reached):
            finding += " For the other qualifying models, the onset could be earlier than the first qualifying window shown."
    return evidence, finding + " The table also shows first qualifying individual years."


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
        valid = annual.dropna(subset=["value"])
        if len(product.models) == 1:
            finding = (f"The annual {query.statistic} averaged {valid.value.mean():.1f} {units} "
                       f"across {count} complete years.")
            if query.statistic == "spell":
                maximum = valid.value.max()
                years = valid.loc[valid.value == maximum, "year"]
                finding = (f"The longest spell was {maximum:g} days, first recorded in {years.iloc[0]} "
                           f"within the selected years. {finding}")
        else:
            means = valid.groupby("model").value.mean()
            finding = (f"Across {len(means)} models with complete years, the average annual {query.statistic} "
                       f"ranged from {means.min():.1f} to {means.max():.1f} {units} by model.")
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
        if len(trends) == 1:
            slope = trends[0][f"change ({units}/decade)"]
            if np.isfinite(slope):
                finding = f"The fitted change is {slope:+.2f} {units} per decade across the available years."
    elif query.operation == "crossing":
        evidence, finding = _describe_crossing(annual, query.crossing_condition)
    if count == 0:
        finding = "No complete year met the data coverage requirement for the selected months."
    months = ", ".join(calendar.month_abbr[n] for n in query.months) if len(query.months) < 12 else "all months"
    condition = (f" Daily condition {label} {query.daily_condition.comparator} {query.daily_condition.threshold:g} "
                 f"{DAILY_UNITS[query.variable]}." if query.daily_condition else "")
    if query.crossing_condition:
        condition += (f" Crossing condition annual count {query.crossing_condition.comparator} "
                      f"{query.crossing_condition.threshold:g} days.")
    scenario = query.scenario or "observed"
    boundary = product.historical_through
    if boundary is not None and query.first_year <= boundary:
        scenario = (f"historical through {boundary}, {scenario} thereafter" if query.last_year > boundary
                    else "historical model run")
    scope = (f"{place.label} district-area average · {product.source} · {scenario} · "
             f"{query.first_year}–{query.last_year} · {months}")
    cover = f"{count} of {len(annual)} requested series-years had complete coverage."
    return OperationResult(
        "daily_climate", f"{label.title()} in {place.label}", list(evidence.columns), _safe_rows(evidence),
        f"Area-weighted district daily values, with at least {MIN_VALID_AREA:.0%} valid polygon area per day. "
        f"Annual {query.statistic} over {months} requires all selected dates on each source calendar. "
        "Models are calculated individually and the annual evidence preserves missing years." + condition,
        coverage={"series_years_requested": len(annual), "series_years_complete": count},
        notes=[f"Selection: {scope}.", "The result describes district-area averages on the source grid."],
        facts={"key_finding": finding, "coverage_text": cover, "scope": scope, "conditions": condition.strip(),
               "annual_rows": _safe_rows(annual), "units": units},
    )
