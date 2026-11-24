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
from india_resilience_tool.assistant.operations import ModelSpread, OperationResult, model_spread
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
_OBSERVED = re.compile(r"\b(?:observed|observations?|IMD|weather station records?)\b", re.IGNORECASE)
_CLIMATE = re.compile(r"\b(?:rain\w*|precipitation|heat|temperatures?|tmax|tmin|climate|drought|flood\w*)\b|°\s*c", re.I)
_HISTORICAL = re.compile(r"\b(?:historical|past|reference period)\b", re.I)
_MODELED = re.compile(r"\b(?:climate models?|model(?:ed|led)|simulat\w*)\b", re.I)
_PROJECTED = re.compile(r"\b(?:project\w*|will|likely|future|SSP)\b", re.IGNORECASE)
_MONTH_NAMES = {name.lower(): month for month, name in enumerate(calendar.month_name) if month}
_MONTH = re.compile(r"\b(" + "|".join(_MONTH_NAMES) + r")\b", re.IGNORECASE)
_SCENARIO_NAMES = {"ssp245": "SSP2-4.5", "ssp585": "SSP5-8.5"}
_PROJECTION_WINDOWS = ((2041, 2060), (2081, 2100))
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
    compare_available_scenarios: bool = False


def observed_climate_request(question: str) -> bool:
    """Identify explicit requests about observed climate in the model-only assistant."""
    return bool(_CLIMATE.search(question) and (_OBSERVED.search(question) or
                (re.search(r"\bhistorical record\b", question, re.I) and not _MODELED.search(question))))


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
    if observed_climate_request(question):
        raise DailyRequestError("This question requires climate observations. Ask IRT uses historical model simulations "
                                "and future projections")
    source = "projection"
    scenario = stated_scenario(question.replace("–", "-"))
    explicit_scenarios = {re.sub(r"\W", "", word.lower()) for word in _SCENARIO_TOKEN.findall(question)}
    if (len(explicit_scenarios) > 1 or explicit_scenarios and scenario not in ("ssp245", "ssp585")
            or re.search(r"\brcp\s*\d", question, re.IGNORECASE)):
        raise DailyRequestError("Select one supported SSP scenario for the daily projections")
    historical_only = scenario == "historical" or bool(
        _HISTORICAL.search(question) and not _PROJECTED.search(question) and not scenario)
    if historical_only:
        scenario = None
    groups = places_named_in(re.sub(r"['’]s\b", "", question, flags=re.IGNORECASE), places)
    if len(groups) != 1 or len(groups[0]) != 1:
        raise DailyRequestError("Name one published pilot district, adding its state if the name is shared")
    place = groups[0][0]
    available = [p for p in reader.products if p.level == "district" and p.variable == variable and place.key in p.unit_keys]
    selection = [p for p in available if p.source_kind == source and (not scenario or p.scenario == scenario)]
    if not selection:
        raise DailyRequestError(f"The pilot has no daily modeled {DAILY_LABELS[variable]} series for {place.label}"
                                + (f" under {scenario.upper()}" if scenario else ""))
    product = next((p for p in selection if p.scenario == "ssp245"), selection[0])
    crossing = bool(_ANNUAL_COUNT.search(question) and re.search(r"\b(?:when|start|first)\b", question, re.I) and count)
    default_first = min(product.years)
    if product.historical_through is not None and not crossing:
        default_first = product.historical_through + 1
    first, last = (min(years), max(years)) if years else (default_first, max(product.years))
    if historical_only:
        boundary = product.historical_through
        if boundary is None or years and max(years) > boundary:
            raise DailyRequestError(f"No historical model series covers the requested period for "
                                    f"{place.label} and {DAILY_LABELS[variable]}")
        first, last = (first, last) if years else (min(product.years), boundary)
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
                      window_matches if len(window_matches) == 2 else (),
                      compare_available_scenarios=crossing and not scenario and not historical_only), product, place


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
                     "first qualifying 10-year window ends": end, "onset evidence": status})
    evidence = pd.DataFrame(rows, dtype=object)
    reached = evidence["first qualifying 10-year window ends"].dropna()
    finding = f"{len(reached)} of {len(rows)} series met the criterion on a complete trailing 10-year average."
    if len(reached):
        start, end = min(reached), max(reached)
        years = str(start) if start == end else f"{start}–{end}"
        bracketed = sum(row["onset evidence"] == "Bracketed by prior complete window" for row in rows)
        finding += f" The first qualifying windows end in {years}. {bracketed} had a preceding complete window below the cutoff."
        if bracketed < len(reached):
            finding += " For the other qualifying models, the onset could be earlier than the first qualifying window shown."
    return evidence, finding + " The table also shows first qualifying individual years."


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
    complete_decades = years_with_data.rolling(10, min_periods=10).sum()
    prior = [int(end) for end in complete_decades.index[complete_decades.eq(10)]
             if boundary is not None and end <= boundary]
    narrative = []
    for end in prior:
        means = _window_means(annual, end - 9, end)
        spread = model_spread(means)
        if spread is None:
            continue
        count = int(query.crossing_condition.matches(means).sum())
        narrative.append(f"In the earliest complete historical simulation window ({end - 9}–{end}), "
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
