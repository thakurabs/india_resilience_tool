"""Deterministic analytical operations (ARCHITECTURE.md 15.3c).

Pure functions over pandas frames read from the published bundle. The model chooses an
operation and its parameters; these functions do every calculation. Each returns an
``OperationResult`` that carries its method, coverage and notes so the answer can disclose
them. Methods here are prototype choices marked for scientific review:

- Ranking ties: values equal at the displayed precision (0.1) are tied; all units tied
  with the last place in the shortlist are included.
- Relative (%) change: only for count metrics (units "days"); temperatures and percentage
  metrics report absolute change only (a relative change of a temperature or a percentage
  is not meaningful).
- Threshold crossing: series = historical model runs up to 2014, then the chosen scenario.
  "First single year" and "first year the trailing 10-year average reaches the threshold"
  are both reported; the per-model view uses the 10-year average.
- Model agreement: change = mean over the future period minus mean over 1990-2010, per
  model; agreement = share of models whose change has the same sign as the median change.
"""

from __future__ import annotations

import math
import operator
import re
from dataclasses import dataclass, field
from typing import Any, NamedTuple, Optional

import numpy as np
import pandas as pd

from india_resilience_tool.assistant.data import Place

DISPLAY_DECIMALS = 1
ROLLING_YEARS = 10
HISTORICAL_LAST_YEAR = 2014
MIN_MODELS = 5


class ModelSpread(NamedTuple):
    """Median, extremes and contributing count for one value per model."""

    median: float
    low: float
    high: float
    count: int


def model_spread(values: pd.Series) -> ModelSpread | None:
    """Summarize finite model values with equal representation per model."""
    numeric = pd.to_numeric(values, errors="coerce").to_numpy(dtype=float, na_value=np.nan)
    valid = numeric[np.isfinite(numeric)]
    if not len(valid):
        return None
    return ModelSpread(float(np.median(valid)), float(valid.min()), float(valid.max()), len(valid))

# One representative indicator per physical concern, in a stable order.
_PROFILE_HIGHLIGHT_GROUPS = (
    ("txge35_extreme_heat_days", "txge30_hot_days", "txx_annual_max", "tx90p_hot_days_pct"),
    ("tasmin_tropical_nights_gt25",),
    ("wbgt_outdoor_route_b_days_ge_30", "wbgt_shade_stull_days_ge_30", "twb_days_ge_28"),
)


@dataclass
class OperationResult:
    """Structured output of one operation."""

    operation: str
    title: str
    columns: list[str]
    rows: list[dict[str, Any]]
    method: str
    coverage: dict[str, Any] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)
    facts: dict[str, Any] = field(default_factory=dict)

    def numbers(self) -> list[float]:
        """Every number in rows and facts, for checking numbers quoted in the answer."""
        found: list[float] = []

        def add(value: Any) -> None:
            if isinstance(value, bool):
                return
            if isinstance(value, (int, float, np.integer, np.floating)) and math.isfinite(float(value)):
                found.append(float(value))
            elif isinstance(value, str):
                # Digits inside names ("24 Paraganas North") may be quoted.
                found.extend(float(x) for x in re.findall(r"\d+(?:\.\d+)?", value))
            elif isinstance(value, (list, tuple)):
                for item in value:
                    add(item)
            elif isinstance(value, dict):
                for item in value.values():
                    add(item)

        for row in self.rows:
            add(row)
        add(self.facts)
        add(self.coverage)
        return found


def _round(value: Any) -> Optional[float]:
    if value is None:
        return None
    number = float(value)
    return round(number, DISPLAY_DECIMALS) if math.isfinite(number) else None


def _relative_change_allowed(units: str) -> bool:
    return units.strip().lower() == "days"


def rank(frame: pd.DataFrame, column: str, *, limit: int, higher_is_worse: bool, label: str, units: str,
         scope_label: str, details: Optional[dict[str, str]] = None, level: str = "district",
         include_keys: bool = False) -> OperationResult:
    """Rank places by one published column, retaining ties at the cutoff.

    Args:
        frame: Master rows with state, district, the ranking column and block where applicable.
        column: Master column to rank.
        limit: Shortlist size requested (>= 1).
        higher_is_worse: Whether higher values should appear first.
        label, units: For the result title and notes.
        scope_label: Description of the comparison population (e.g. "districts in Maharashtra").
        details: Additional numeric columns to return with each district, keyed by source column.
        level: Administrative level, with block names shown alongside parent districts.
        include_keys: Retain the ranked keys for downstream comparisons on the same pool.
    """
    if limit < 1:
        raise ValueError("limit must be at least 1")
    if column not in frame.columns:
        raise KeyError(f"Column not published: {column}")
    details = details or {}
    names = ["block", "district", "state"] if level == "block" else ["district", "state"]
    key = f"{level}_key"
    required = [*names, column, *details, *([key] if include_keys else [])]
    data = frame[required].copy()
    # Published values are float32; widen before rounding so 158.1 does not print as 158.10000610.
    data["value"] = pd.to_numeric(data[column], errors="coerce").astype("float64")
    finite = data[np.isfinite(data["value"])].copy()
    missing = data[~np.isfinite(data["value"])]
    finite["shown"] = finite["value"].round(DISPLAY_DECIMALS)
    finite = finite.sort_values(["shown", *names], ascending=[not higher_is_worse, *([True] * len(names))],
                                kind="mergesort")
    finite["rank"] = finite["shown"].rank(method="min", ascending=not higher_is_worse).astype(int)
    notes: list[str] = []
    if finite.empty:
        selected = finite
    else:
        cutoff_index = min(limit, len(finite)) - 1
        cutoff = finite["shown"].iloc[cutoff_index]
        selected = finite[(finite["shown"] >= cutoff) if higher_is_worse else (finite["shown"] <= cutoff)]
        if len(selected) > limit:
            notes.append(f"{len(selected) - limit} more {level}(s) tie with the last place at {cutoff:g} {units} and are included.")
    rows = [{"rank": int(r["rank"]), **{name: r[name] for name in names}, "value": float(r["shown"]),
             **{heading: float(r[source]) if pd.notna(r[source]) and math.isfinite(float(r[source])) else None
                for source, heading in details.items()}}
            for _, r in selected.iterrows()]
    direction = "highest" if higher_is_worse else "lowest"
    return OperationResult(
        operation="rank",
        title=f"{direction.capitalize()} {label} among {scope_label}",
        columns=["rank", *names, "value", *details.values()],
        rows=rows,
        method=f"Ranked by {column}; {direction} value first; ties = equal at {DISPLAY_DECIMALS} decimal place.",
        coverage={"units_total": int(len(data)), "units_with_values": int(len(finite)),
                  "units_missing": int(len(missing)), "missing_examples": missing[level].head(10).tolist()},
        notes=notes,
        facts={"requested": int(limit), "returned": int(len(rows)),
               **({"selected_keys": selected[key].tolist()} if include_keys else {})},
    )


def rank_with_filter(
    frame: pd.DataFrame, column: str, filter_frame: pd.DataFrame, filter_column: str, *,
    limit: int, higher_is_worse: bool, label: str, units: str, scope_label: str,
    filter_label: str, comparator: str, threshold: float,
) -> OperationResult:
    """Filter the full district pool by one annual indicator, then rank the qualifying districts."""
    key = _require_district_keys(frame, filter_frame)
    filter_rows = filter_frame[[key, filter_column]].rename(columns={filter_column: "filter_value"})
    districts = frame[[key, "state", "district", column]].merge(filter_rows, on=key, how="outer",
                                                                validate="one_to_one")
    sort_values = pd.to_numeric(districts[column], errors="coerce")
    filter_values = pd.to_numeric(districts["filter_value"], errors="coerce").astype("float64")
    has_both = np.isfinite(sort_values) & np.isfinite(filter_values)
    compare = {">": operator.gt, "≥": operator.ge, "<": operator.lt, "≤": operator.le}[comparator]
    passes = compare(filter_values, threshold)
    qualifies = has_both & passes
    shown = filter_values.round(DISPLAY_DECIMALS)
    districts["filter_value"] = shown.where(compare(shown, threshold) == passes, filter_values)

    filter_heading = f"{filter_label} (nights/year)"
    days_units = "days/year" if units == "days" else units
    sort_heading = f"{label} ({days_units})"
    result = rank(districts.loc[qualifies], column, limit=limit, higher_is_worse=higher_is_worse,
                  label=label, units=days_units, scope_label=scope_label,
                  details={"filter_value": filter_heading})
    for row in result.rows:
        row[sort_heading] = row.pop("value")
    result.columns = ["rank", "district", "state", sort_heading, filter_heading]
    total, evaluated, qualifying = len(districts), int(has_both.sum()), int(qualifies.sum())
    condition = f"{filter_label} {comparator} {str(threshold).removesuffix('.0')} nights/year"
    result.title += f" with {condition}"
    result.method = (f"Applied {condition} to stored values before ranking. "
                     "Displayed extra precision where rounding would change the filter outcome. "
                     f"The indicators summarize annual district conditions separately. {result.method}")
    result.coverage = {"units_total": total, "units_with_both": evaluated, "units_missing": total - evaluated,
                       "units_qualifying": qualifying}
    result.facts["key_finding"] = (
        f"For {scope_label}, {evaluated} of {total} published districts had both values. "
        f"{qualifying} met the filter ({condition})."
    )
    return result


def _require_district_keys(*masters: pd.DataFrame) -> str:
    key = "district_key"
    for master in masters:
        if key not in master or master[key].isna().any() or master[key].eq("").any() or master[key].duplicated().any():
            raise ValueError("Each district master needs a non-empty, unique district key for every row.")
    return key


@dataclass(frozen=True)
class ScreenMinimum:
    """Lower bound for one annual indicator in the joint district screen."""

    value: float
    inclusive: bool = True

    @property
    def symbol(self) -> str:
        """Comparison symbol as displayed in the method and evidence."""
        return "≥" if self.inclusive else ">"

    def meets(self, values: pd.Series) -> pd.Series:
        """Compare using the stored values, with the selected boundary rule."""
        return values.ge(self.value) if self.inclusive else values.gt(self.value)


def screen_heat_drought(
    heat: pd.DataFrame, heat_column: str, drought: pd.DataFrame, drought_column: str, *,
    heat_minimum: ScreenMinimum, drought_minimum: ScreenMinimum, sort_by: Optional[str] = None,
    previous_minima: Optional[tuple[ScreenMinimum, ScreenMinimum]] = None,
    provisional: tuple[str, ...] = (),
) -> OperationResult:
    """Apply both lower bounds to aligned district masters and retain every published district."""
    key = _require_district_keys(heat, drought)
    heat_heading = "Tmax ≥35°C (days/year)"
    drought_heading = "SPI-3 below −1 (months/year)"
    metadata = [key, "state", "district"]
    districts = heat[[*metadata, heat_column]].rename(columns={heat_column: heat_heading}).merge(
        drought[[*metadata, drought_column]].rename(columns={drought_column: drought_heading}),
        on=key, how="outer", validate="one_to_one", suffixes=("", "_drought"),
    )
    for name in ("district", "state"):
        districts[name] = districts[name].combine_first(districts.pop(f"{name}_drought"))

    headings = [heat_heading, drought_heading]
    values = districts[headings].apply(pd.to_numeric, errors="coerce").astype("float64")
    values = values.where(np.isfinite(values))
    evaluated = values.notna().all(axis=1)
    hot = heat_minimum.meets(values[heat_heading])
    dry = drought_minimum.meets(values[drought_heading])
    meets_both = evaluated & hot & dry
    districts["Screen result"] = np.select(
        [~evaluated, hot & dry, hot, dry],
        ["Unevaluable", "Both", "Heat only", "Drought only"], default="Neither",
    )
    qualifying = districts.loc[meets_both].sort_values(["state", "district"])

    # A district near either boundary matters when it clears the other criterion.
    near = []
    for heading, minimum, other_passes in ((heat_heading, heat_minimum, dry), (drought_heading, drought_minimum, hot)):
        pool = values[heading].loc[evaluated & other_passes]
        for meets in (True, False):
            index = (pool.loc[minimum.meets(pool) == meets] - minimum.value).abs().nsmallest(1).index
            if len(index):
                i = index[0]
                near.append({"district": districts.at[i, "district"], "state": districts.at[i, "state"],
                             "indicator": heading, "value": float(pool.at[i]), "meets_cutoff": meets})

    for heading, minimum in zip(headings, (heat_minimum, drought_minimum)):
        raw = values[heading]
        shown = raw.round(2)
        districts[heading] = shown.where(minimum.meets(shown) == minimum.meets(raw), raw)
    districts["_group"] = districts["Screen result"].map(
        {"Both": 0, "Heat only": 1, "Drought only": 1, "Neither": 2, "Unevaluable": 3})
    sort_heading = {"heat": heat_heading, "drought": drought_heading}.get(sort_by)
    ordering = ["_group", "state", "district"]
    if sort_heading:
        districts["_sort"] = -values[sort_heading]
        ordering.insert(1, "_sort")
    columns = ["district", "state", *headings, "Screen result"]
    facts = {"qualifying": [f"{row['district']} ({row['state']})"
                            for row in qualifying[metadata].to_dict(orient="records")], "near_cutoff": near}
    if provisional and evaluated.any():
        sensitivity = []
        for name, heading, minimum, other_passes, step in (
            ("heat", heat_heading, heat_minimum, dry, 10), ("drought", drought_heading, drought_minimum, hot, .25),
        ):
            if name not in provisional:
                continue
            counts = [int((evaluated & other_passes & ScreenMinimum(value).meets(values[heading])).sum())
                      for value in (minimum.value - step, minimum.value + step)]
            sensitivity.append((name, step, *counts))
        facts["sensitivity"] = sensitivity
    if previous_minima is not None:
        before_heat, before_drought = previous_minima
        before = evaluated & before_heat.meets(values[heat_heading]) & before_drought.meets(values[drought_heading])
        districts["Shortlist change"] = np.select(
            [meets_both & ~before, before & ~meets_both], ["Entered", "Left"], default="")
        facts["previous_qualifying"] = int(before.sum())
        columns.append("Shortlist change")
    districts = districts.sort_values(ordering)
    displayed = districts[columns].astype(object)
    counts = districts["Screen result"].value_counts()
    return OperationResult(
        operation="screen_heat_drought",
        title="Heat and meteorological drought screening evidence",
        columns=columns,
        rows=displayed.where(displayed.notna(), None).to_dict(orient="records"),
        method=(f"Joined {heat_column} and {drought_column} by published district key. "
                f"Applied {heat_minimum.symbol}{heat_minimum.value:g} heat days/year and "
                f"{drought_minimum.symbol}{drought_minimum.value:g} drought months/year to the stored values. "
                "Values are displayed to two decimals, with extra precision when rounding changes membership."),
        coverage={"units_total": len(districts), "units_with_both": int(evaluated.sum()),
                  "units_missing": int(counts.get("Unevaluable", 0)), "units_qualifying": len(qualifying),
                  "units_heat_only": int(counts.get("Heat only", 0)),
                  "units_drought_only": int(counts.get("Drought only", 0)),
                  "units_neither": int(counts.get("Neither", 0))},
        facts=facts,
    )


def screen_places(
    frame: pd.DataFrame, column: str, candidates: list[Place], *, review_slots: int, metric_label: str,
) -> OperationResult:
    """Prioritize named districts for outdoor-heat assessment using the published annual indicator."""
    if not 1 <= review_slots <= len(candidates):
        raise ValueError("Review slots must be within the number of named districts.")
    roster = pd.DataFrame(
        [{"district_key": candidate.key, "district": candidate.district, "state": candidate.state}
         for candidate in candidates],
    )
    values = frame.loc[frame["district_key"].isin(roster["district_key"]), ["district_key", column]]
    scoped = roster.merge(values, on="district_key", how="left", validate="one_to_one")
    ranking = rank(scoped, column, limit=len(candidates), higher_is_worse=True,
                   label=metric_label, units="days/year", scope_label="the named districts")
    rows = ranking.rows
    evaluated = len(rows)
    shortlist = [row for row in rows if row["rank"] <= review_slots]
    tied = [row for row in shortlist if row["rank"] == shortlist[-1]["rank"]] if len(shortlist) > review_slots else []
    first = shortlist[:len(shortlist) - len(tied)]
    outside = rows[len(shortlist):]

    def names(group: list[dict[str, Any]]) -> str:
        return ", ".join(f"{row['district']} ({row['state']})" for row in group)

    if first:
        qualifier = " among the districts with data" if evaluated < len(candidates) else ""
        finding = (f"**Review {names(first)} first for outdoor heat{qualifier}.** "
                   "They have the most projected days per year with outdoor WBGT at or above 30°C "
                   "among the candidates with values.")
    elif tied:
        finding = "**Use local evidence to allocate the review slots among the tied districts.**"
    else:
        finding = "**The shortlist is undetermined.** The published data has no value for any named district."

    if tied:
        remaining = review_slots - len(first)
        finding += (f" {names(tied)} tie at {tied[0]['value']:g} days/year for "
                    f"{remaining} remaining review {'slot' if remaining == 1 else 'slots'}.")
    elif shortlist and outside:
        alternatives = [row for row in outside if row["rank"] == outside[0]["rank"]]
        gap = round(shortlist[-1]["value"] - alternatives[0]["value"], DISPLAY_DECIMALS)
        finding += (f" Closest alternative{'s' if len(alternatives) > 1 else ''} by this measure: {names(alternatives)} "
                    f"at {alternatives[0]['value']:g} days/year, {gap:g} fewer than the cutoff.")

    valid = np.isfinite(pd.to_numeric(scoped[column], errors="coerce").astype("float64"))
    missing = scoped.loc[~valid, ["district", "state"]]
    missing_rows = missing.to_dict(orient="records")
    coverage = f"{evaluated} of {len(candidates)} named districts had values."
    if missing_rows:
        coverage += f" Review priority is unresolved for {names(missing_rows)}."
        if 0 < evaluated < review_slots:
            coverage += f" The available values support only {evaluated} of the {review_slots} requested reviews."
    details = (
        [{**row, "review status": "Review first"} for row in first]
        + [{**row, "review status": "Tie at cutoff"} for row in tied]
        + [{**row, "review status": "Outside shortlist"} for row in outside]
        + [{**row, "rank": None, "value": None, "review status": "No published value"} for row in missing_rows]
    )
    return OperationResult(
        operation="screen_places",
        title="Outdoor heat screening evidence",
        columns=["rank", "district", "state", "value", "review status"],
        rows=details,
        method=f"Screened the named districts for {review_slots} reviews using {metric_label}. {ranking.method}",
        coverage=ranking.coverage,
        facts={"key_finding": finding, "coverage_text": coverage},
    )


def compare(frame_row: pd.Series, column_a: str, column_b: str, *, label_a: str, label_b: str, units: str,
            place_label: str, metric_label: str) -> OperationResult:
    """Compare one district between two published selections (period or scenario)."""
    a = pd.to_numeric(pd.Series([frame_row.get(column_a)]), errors="coerce").iloc[0]
    b = pd.to_numeric(pd.Series([frame_row.get(column_b)]), errors="coerce").iloc[0]
    notes: list[str] = []
    change = None if not (math.isfinite(a) and math.isfinite(b)) else b - a
    relative = None
    if change is not None and _relative_change_allowed(units):
        if abs(a) >= 1.0:
            relative = 100.0 * change / a
        else:
            notes.append("Relative change not reported: the reference value is below 1 day.")
    elif change is not None:
        notes.append(f"Relative change not reported for metrics in {units}; absolute change only.")
    if change is None:
        notes.append("At least one value is missing; no change computed.")
    row = {"district": place_label, label_a: _round(a), label_b: _round(b), "change": _round(change),
           "change_pct": _round(relative)}
    if change is None:
        finding = f"{metric_label} comparison for {place_label} is incomplete. At least one selection has no value."
    else:
        labels = (f"{row[label_a]:g} {units} in {label_a}", f"{row[label_b]:g} {units} in {label_b}")
        shown_change = row["change"]
        direction = "an increase" if shown_change > 0 else "a decrease"
        summary = f"{direction} of {abs(shown_change):g} {units}" if shown_change else "equal at the displayed precision"
        finding = f"{metric_label} for {place_label} moved from {labels[0]} to {labels[1]}, {summary}."
    return OperationResult(
        operation="compare",
        title=f"{metric_label}: {label_a} vs {label_b} for {place_label}",
        columns=["district", label_a, label_b, "change", "change_pct"],
        rows=[row],
        method=f"Change = {column_b} minus {column_a}.",
        facts={"key_finding": finding},
        notes=notes,
    )


def compare_places(frame: pd.DataFrame, column: str, keys: list[str], *, units: str, metric_label: str,
                   selection_label: str) -> OperationResult:
    """One metric for several named districts side by side, with differences from the first."""
    data = frame[frame["district_key"].isin(keys)].copy()
    data["value"] = pd.to_numeric(data[column], errors="coerce").astype("float64")
    order = {key: i for i, key in enumerate(keys)}
    data = data.sort_values("district_key", key=lambda s: s.map(order))
    first = data["value"].iloc[0] if not data.empty else float("nan")
    rows = [{"district": r["district"], "state": r["state"], "value": _round(r["value"]),
             "difference_from_first": _round(r["value"] - first) if i else None}
            for i, (_, r) in enumerate(data.iterrows())]
    notes = []
    missing = [k for k in keys if k not in set(data["district_key"])]
    if missing:
        notes.append(f"No published value for: {', '.join(missing)}.")
    facts: dict[str, Any] = {}
    finite = [r for r in rows if r["value"] is not None]
    if len(finite) >= 2:
        facts["key_finding"] = _compare_places_finding(finite, units=units, metric_label=metric_label,
                                                       selection_label=selection_label)
    return OperationResult(
        operation="compare_places",
        title=f"{metric_label} by district ({selection_label})",
        columns=["district", "state", "value", "difference_from_first"],
        rows=rows,
        method=f"Values of {column}; difference = district minus the first district listed. "
               "The data shows the values, not the reasons for the difference.",
        coverage={"requested": len(keys), "returned": len(rows)},
        notes=notes,
        facts=facts,
    )


def _compare_places_finding(rows: list[dict[str, Any]], *, units: str, metric_label: str,
                            selection_label: str) -> str:
    """Code-written key finding scoped to the one metric compared (CHG-0865).

    It states which district is higher on this metric only, so the explanation cannot turn a
    single-hazard comparison into a verdict on a broader claim (such as overall heat risk).
    Values equal at display precision are reported as equal.
    """
    scope = f"On {metric_label} ({selection_label})"
    if len(rows) == 2:
        a, b = rows
        if a["value"] == b["value"]:
            return f"{scope}, {a['district']} and {b['district']} are equal ({a['value']:g} {units})."
        high, low = (a, b) if a["value"] > b["value"] else (b, a)
        return (f"{scope}, {high['district']} is higher than {low['district']} "
                f"({high['value']:g} vs {low['value']:g} {units}). This compares this metric only.")
    ordered = sorted(rows, key=lambda r: r["value"], reverse=True)
    top = [r for r in ordered if r["value"] == ordered[0]["value"]]
    names = " and ".join(r["district"] for r in top)
    return (f"{scope}, {names} {'has' if len(top) == 1 else 'share'} the highest value "
            f"({ordered[0]['value']:g} {units}); the lowest is {ordered[-1]['district']} "
            f"({ordered[-1]['value']:g} {units}). This compares this metric only.")


def profile(rows: dict[str, Optional[pd.Series]], entries: dict[str, Any], *, scenario: str, period: str,
            statistic: str, baseline: tuple[str, str], place_label: str) -> OperationResult:
    """Values of several metrics for one district: baseline, selected future, and change."""
    out: list[dict[str, Any]] = []
    gaps: list[str] = []
    incomplete: list[str] = []
    paired: dict[str, dict[str, Any]] = {}
    for slug, entry in entries.items():
        row = rows.get(slug)
        base_col = entry.column(*baseline, statistic)
        future_col = entry.column(scenario, period, statistic)
        if row is None or base_col not in row or future_col not in row:
            gaps.append(entry.label)
            continue
        base = pd.to_numeric(pd.Series([row[base_col]]), errors="coerce").iloc[0]
        future = pd.to_numeric(pd.Series([row[future_col]]), errors="coerce").iloc[0]
        change = future - base if math.isfinite(base) and math.isfinite(future) else None
        values = {"metric": entry.label, "units": entry.units, "baseline": _round(base), "future": _round(future),
                  "change": _round(change)}
        out.append(values)
        if values["change"] is None:
            incomplete.append(entry.label)
        else:
            paired[slug] = values
    notes = [f"Not available for this selection: {', '.join(gaps)}."] if gaps else []
    if incomplete:
        notes.append(f"Missing a value in one or both periods: {', '.join(incomplete)}.")
    highlights = []
    for group in _PROFILE_HIGHLIGHT_GROUPS:
        slug = next((slug for slug in group if slug in paired), None)
        if slug is not None:
            summary = dict(paired[slug])
            if summary["units"] == "days":
                summary["units"] = "nights/year" if slug == "tasmin_tropical_nights_gt25" else "days/year"
            highlights.append(summary)
    # Match the direction stated in the summary to the displayed endpoint values.
    changes = [row["future"] - row["baseline"] for row in paired.values()]
    return OperationResult(
        operation="profile",
        title=f"Heat indicators for {place_label}",
        columns=["metric", "units", "baseline", "future", "change"],
        rows=out,
        method=f"baseline = {baseline[0]} {baseline[1]}; future = {scenario} {period}; statistic = ensemble {statistic}.",
        coverage={"metrics_requested": len(entries), "metrics_returned": len(out), "metrics_compared": len(paired)},
        notes=notes,
        facts={"highlights": highlights, "increasing": sum(value > 0 for value in changes),
               "decreasing": sum(value < 0 for value in changes), "unchanged": changes.count(0)},
    )


def _scenario_series(frame: pd.DataFrame, scenario: str, value_column: str) -> pd.Series:
    """Historical runs to 2014 joined to ``scenario`` from 2015, indexed by year."""
    hist = frame[(frame["scenario"] == "historical") & (frame["year"] <= HISTORICAL_LAST_YEAR)]
    fut = frame[(frame["scenario"] == scenario) & (frame["year"] > HISTORICAL_LAST_YEAR)]
    series = pd.concat([hist, fut]).groupby("year")[value_column].mean().sort_index()
    return pd.to_numeric(series, errors="coerce")


def _first_year(series: pd.Series, threshold: float, comparator: str) -> Optional[int]:
    hits = series[series.gt(threshold) if comparator == ">" else series.ge(threshold)]
    return int(hits.index[0]) if not hits.empty else None


def threshold_crossing(ensemble: pd.DataFrame, models: pd.DataFrame, *, scenario: str, threshold: float,
                       units: str, metric_label: str, place_label: str, comparator: str = "≥") -> OperationResult:
    """When a district's yearly value first reaches ``threshold`` (ensemble and per model)."""
    series = _scenario_series(ensemble, scenario, "median")
    rolling = series.rolling(ROLLING_YEARS, min_periods=ROLLING_YEARS).mean()
    first_single = _first_year(series, threshold, comparator)
    first_sustained = _first_year(rolling, threshold, comparator)
    notes: list[str] = []
    if first_sustained is not None and first_sustained <= HISTORICAL_LAST_YEAR:
        notes.append("Premise check: the threshold is already reached in the historical model runs, so the "
                     "question of when it starts has no future answer; the earliest years are reported.")
    elif first_sustained is not None and first_sustained < HISTORICAL_LAST_YEAR + ROLLING_YEARS:
        notes.append(f"The first {ROLLING_YEARS}-year window reaching the threshold mixes historical runs and "
                     f"{scenario} years.")
    per_model: list[int] = []
    model_count = 0
    for _, group in models.groupby("model"):
        model_series = _scenario_series(group, scenario, "value")
        if model_series.empty:
            continue
        model_count += 1
        year = _first_year(model_series.rolling(ROLLING_YEARS, min_periods=ROLLING_YEARS).mean(), threshold, comparator)
        if year is not None:
            per_model.append(year)
    if model_count and model_count < MIN_MODELS:
        notes.append(f"Only {model_count} models available; per-model results are indicative.")
    last_year = int(series.index.max()) if not series.empty else None
    facts = {
        "threshold": float(threshold),
        "comparator": comparator,
        "first_single_year": first_single,
        "first_10yr_average_year": first_sustained,
        "models_total": model_count,
        "models_crossing": len(per_model),
        "model_year_earliest": min(per_model) if per_model else None,
        "model_year_median": int(np.median(per_model)) if per_model else None,
        "model_year_latest": max(per_model) if per_model else None,
        "series_last_year": last_year,
    }
    if first_sustained is None:
        notes.append(f"The ensemble 10-year average does not reach {threshold:g} {units} by {last_year}.")
        facts["key_finding"] = (f"The ensemble 10-year average does not reach {threshold:g} {units} by {last_year}; "
                                f"{len(per_model)} of {model_count} models reach it.")
    else:
        facts["key_finding"] = (f"The ensemble 10-year average first reaches {threshold:g} {units} in {first_sustained}"
                                + (f"; the first single year meeting the criterion is {first_single}" if first_single else "")
                                + f"; {len(per_model)} of {model_count} models reach it by {last_year}.")
    rows = [{"measure": "first single year (ensemble median)", "year": first_single},
            {"measure": f"first year the {ROLLING_YEARS}-year average reaches the threshold", "year": first_sustained},
            {"measure": "models reaching it", "year": f"{len(per_model)} of {model_count}"},
            {"measure": "model range (earliest / median / latest)",
             "year": f"{facts['model_year_earliest']} / {facts['model_year_median']} / {facts['model_year_latest']}"}]
    return OperationResult(
        operation="threshold_crossing",
        title=f"{metric_label} reaching {threshold:g} {units} in {place_label} ({scenario})",
        columns=["measure", "year"],
        rows=rows,
        method=(f"Yearly ensemble median: historical runs to {HISTORICAL_LAST_YEAR}, then {scenario}. "
                f"Crossing criterion {comparator}{threshold:g} {units}. "
                f"Sustained = trailing {ROLLING_YEARS}-year average; year shown = last year of the window."),
        coverage={"models_total": model_count},
        notes=notes,
        facts=facts,
    )


def _window_mean(frame: pd.DataFrame, scenario: str, start: int, end: int) -> Optional[float]:
    part = frame[(frame["scenario"] == scenario) & (frame["year"] >= start) & (frame["year"] <= end)]
    values = pd.to_numeric(part["value"], errors="coerce").dropna()
    return float(values.mean()) if not values.empty else None


def model_agreement(models: pd.DataFrame, *, scenario: str, period: str, baseline_period: str, units: str,
                    metric_label: str, place_label: str) -> OperationResult:
    """Share of models agreeing on the direction of change between baseline and future period."""
    b0, b1 = (int(x) for x in baseline_period.split("-"))
    f0, f1 = (int(x) for x in period.split("-"))
    changes: list[float] = []
    names: list[str] = []
    for model_name, group in models.groupby("model"):
        base = _window_mean(group, "historical", b0, b1)
        future = _window_mean(group, scenario, f0, f1)
        if base is not None and future is not None:
            changes.append(future - base)
            names.append(str(model_name))
    notes: list[str] = []
    if not changes:
        notes.append("No model has values for both periods.")
        return OperationResult("model_agreement", f"Model agreement for {place_label}", [], [], "", notes=notes)
    median_change = float(np.median(changes))
    sign = np.sign(median_change)
    agree = int(sum(1 for c in changes if np.sign(c) == sign)) if sign != 0 else 0
    increasing = int(sum(1 for c in changes if c > 0))
    decreasing = int(sum(1 for c in changes if c < 0))
    if len(changes) < MIN_MODELS:
        notes.append(f"Only {len(changes)} models available; agreement is indicative.")
    disagreeing = [f"{n} ({_round(c):+g})" for n, c in zip(names, changes) if sign != 0 and np.sign(c) != sign]
    if disagreeing:
        notes.append(f"Models changing in the opposite direction to the median: {', '.join(disagreeing)}.")
    facts = {"models_total": len(changes), "models_increase": increasing, "models_decrease": decreasing,
             "models_agree_with_median": agree, "agreement_share_pct": _round(100.0 * agree / len(changes)),
             "median_change": _round(median_change), "smallest_change": _round(min(changes)),
             "largest_change": _round(max(changes))}
    rows = [{"measure": "models showing an increase", "value": increasing},
            {"measure": "models showing a decrease", "value": decreasing},
            {"measure": f"median change ({units})", "value": facts["median_change"]},
            {"measure": f"range of model changes ({units})", "value": f"{facts['smallest_change']} to {facts['largest_change']}"}]
    return OperationResult(
        operation="model_agreement",
        title=f"Do models agree? {metric_label}, {place_label}, {scenario} {period} vs {baseline_period}",
        columns=["measure", "value"],
        rows=rows,
        method=(f"Per model: mean {f0}-{f1} ({scenario}) minus mean {b0}-{b1} (historical runs). "
                "Agreement = share of models with the same sign as the median change. "
                "Agreement between models is not a probability."),
        coverage={"models_total": len(changes)},
        notes=notes,
        facts=facts,
    )


def _complete_model_means(annual: pd.DataFrame, key: str, scenario: str, period: str) -> pd.Series:
    start, end = map(int, period.split("-"))
    frame = annual[(annual["scenario"] == scenario) & annual["year"].between(start, end)]
    if frame.duplicated([key, "model", "year"]).any():
        raise ValueError("duplicate annual values for a place and climate model")
    values = pd.to_numeric(frame["value"], errors="coerce").astype("float64")
    pairs = frame.assign(value=values.where(np.isfinite(values))).groupby([key, "model"], observed=True)
    summaries = pairs["value"].agg(["count", "mean"])
    return summaries.loc[summaries["count"] == end - start + 1, "mean"]


def shortlist_stability(
    annual: pd.DataFrame, *, candidates: pd.Index, selected: list[str], level: str, scenario: str, period: str,
    limit: int, highest_first: bool,
) -> dict[str, Any]:
    """Compare model-by-model membership at the primary indicator's period-level cutoff."""
    common = shortlist_model_levels(annual, candidates=candidates, level=level, scenario=scenario, period=period).dropna()
    return model_cutoff_membership(common, selected=selected, candidates=len(candidates), limit=limit,
                                   highest_first=highest_first)


def shortlist_model_levels(annual: pd.DataFrame, *, candidates: pd.Index, level: str,
                           scenario: str, period: str) -> pd.DataFrame:
    """Return period means for each district or block and model with a complete window."""
    key = f"{level}_key"
    means = _complete_model_means(annual[annual[key].isin(candidates)], key, scenario, period)
    return means.unstack("model")


def model_cutoff_membership(common: pd.DataFrame, *, selected: list[str], candidates: int,
                            limit: int, highest_first: bool) -> dict[str, Any]:
    """Count model-level shortlist appearances on the comparable candidate set."""
    models = len(common.columns)
    compared = len(common)
    result = {"models": models, "units_comparable": compared, "units_ranked": candidates}
    if models < 2 or compared <= limit:
        return result
    included = common.round(DISPLAY_DECIMALS).rank(axis=0, method="min", ascending=not highest_first).le(limit)
    counts = included.sum(axis=1)
    on_list = counts.reindex(selected).dropna()
    return {
        **result, "variable_membership": int((counts.gt(0) & counts.lt(models)).sum()),
        "shortlisted_comparable": len(on_list), "shortlisted_in_every_model": int(on_list.eq(models).sum()),
        "selected_model_counts": {str(key): int(count) for key, count in on_list.items()},
    }


def paired_model_changes(
    annual: pd.DataFrame, *, scenario: str, period: str, baseline_period: str, keys: set[str],
) -> pd.DataFrame:
    """Return district-by-model changes with a complete series in each period."""
    data = annual.loc[annual["district_key"].isin(keys) & annual["model"].notna()]
    baseline = _complete_model_means(data, "district_key", "historical", baseline_period)
    future = _complete_model_means(data, "district_key", scenario, period)
    return (future - baseline).dropna().unstack("model")


def paired_place_levels(annual: pd.DataFrame, *, places: list[Place], scenario: str, period: str) -> pd.DataFrame:
    """Return one complete period average per place on the same climate models."""
    keys = [place.key for place in places]
    subset = annual.loc[annual["district_key"].isin(keys) & annual["model"].notna()]
    levels = _complete_model_means(subset, "district_key", scenario, period).unstack("model")
    return levels.reindex(keys).dropna(axis=1)


def _adverse_model_shortlists(changes: pd.DataFrame, limit: int, higher_is_worse: bool) -> pd.DataFrame:
    signed = changes if higher_is_worse else -changes
    rounded = signed.round(DISPLAY_DECIMALS)
    return rounded.where(rounded > 0).rank(axis=0, method="min", ascending=False).le(limit)


def cross_hazard_model_agreement(
    changes: dict[str, tuple[pd.DataFrame, bool]], places: list[Place], *, limit: int,
    scenario: str, period: str, baseline_period: str, scope: str,
) -> Optional[OperationResult]:
    """Compare model shortlist agreement across indicators on the same models and districts."""
    frames = [frame for frame, _ in changes.values()]
    models = sorted(set.intersection(*(set(frame.columns) for frame in frames)))
    keys = sorted(set.intersection(*(set(frame[models].dropna().index) for frame in frames)))
    if len(models) < 2 or len(keys) < 2:
        return None
    names = {place.key: place for place in places}
    columns = ["indicator", "most-selected district example", "models for that district",
               "districts selected by any model", "districts selected by every model"]
    rows = []
    shared = set(keys)
    for label, (frame, higher) in changes.items():
        counts = _adverse_model_shortlists(frame.loc[keys, models], limit, higher).sum(axis=1)
        leaders = counts.index[(counts == counts.max()) & counts.gt(0)]
        example = names[leaders[0]].label if len(leaders) else None
        unanimous = set(counts.index[counts.eq(len(models))])
        shared &= unanimous
        rows.append(dict(zip(columns, (label, example, int(counts.max()), int(counts.gt(0).sum()), len(unanimous)))))
    return OperationResult(
        "spatial_agreement", f"Model shortlist agreement across hazards for {scope}", columns, rows,
        (f"Each model's mean for {period} ({scenario}) minus {baseline_period} (historical). "
         f"Each model selects up to {limit} districts on each indicator, including ties at one decimal place. "
         "Selection uses adverse changes only. Model counts describe this ensemble."),
        coverage={"units_total": len(names), "units_comparable": len(keys), "models_used": len(models)},
        facts={"all_models_all_indicators": sorted(names[key].label for key in shared)},
    )


def spatial_agreement(
    annual: pd.DataFrame, places: list[Place], *, scenario: str, period: str, baseline_period: str,
    limit: int, metric_label: str, units: str, higher_is_worse: bool, scope: str,
) -> OperationResult:
    """Count models placing the same district among their largest adverse changes."""
    names = {place.key: place for place in places}
    deltas = paired_model_changes(annual, scenario=scenario, period=period, baseline_period=baseline_period,
                                  keys=set(names))
    models_used = len(deltas.columns)
    common = deltas.dropna()
    coverage = {"units_total": len(names), "units_comparable": len(common),
                "models_published": annual.loc[annual["district_key"].isin(names), "model"].nunique(),
                "models_used": models_used}
    columns = ["district", "state", "models in shortlist", "share of models (%)",
               f"median change ({units})", f"lowest change ({units})", f"highest change ({units})"]
    direction = "increase" if higher_is_worse else "decrease"
    result = OperationResult(
        "spatial_agreement", f"Model shortlist agreement for {scope} · {metric_label}", columns, [],
        (f"Mean annual value in {period} ({scenario}) minus {baseline_period} (historical) in each model. "
         "Require every year in both periods and use the same eligible district set in each model. "
         f"Each model selects up to {limit} districts with the largest {direction}, including cutoff ties at "
         f"{DISPLAY_DECIMALS} decimal place. List districts by model count, then median change in the adverse "
         "direction, then name. Model shares describe this ensemble and do not estimate probabilities."),
        coverage=coverage,
    )
    if models_used < 2 or len(common) < 2:
        result.facts["status"] = "insufficient"
        return result
    if models_used < MIN_MODELS:
        result.notes.append(f"Only {models_used} models had paired data. Treat their agreement as indicative.")
    included = _adverse_model_shortlists(common, limit, higher_is_worse).sum(axis=1)
    result.facts.update(ever_selected=int(included.gt(0).sum()), always_selected=int(included.eq(models_used).sum()))
    summary = pd.DataFrame({
        "count": included, "median": common.median(axis=1), "min": common.min(axis=1), "max": common.max(axis=1),
    })
    summary["district"] = summary.index.map(lambda key: names[key].district)
    summary["state"] = summary.index.map(lambda key: names[key].state)
    ordered = summary[summary["count"] > 0].sort_values(
        ["count", "median", "district", "state"], ascending=[False, not higher_is_worse, True, True])
    result.rows = [
        dict(zip(columns, (row["district"], row["state"], int(row["count"]), _round(100 * row["count"] / models_used),
                           _round(row["median"]), _round(row["min"]), _round(row["max"]))))
        for _, row in ordered.head(limit).iterrows()
    ]
    return result
