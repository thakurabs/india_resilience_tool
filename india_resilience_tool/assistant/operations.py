"""Deterministic analytical operations (ARCHITECTURE.md 15.3c).

Pure functions over pandas frames read from the published bundle. The model chooses an
operation and its parameters; these functions do every calculation. Each returns an
``OperationResult`` that carries its method, coverage and notes so the answer can disclose
them. Method parameters (user-reviewed 2026-11-28, CHG-1040):

- Ranking ties: values equal at the displayed precision (0.1) are tied; all units tied
  with the last place in the shortlist are included.
- Relative (%) change: for counts (days, events, months) and amounts in mm, and only when
  the reference value is at least 1; temperatures, ratios and percentage metrics report
  absolute change only (a relative change of those is not meaningful).
- Threshold crossing (CHG-1047, user ruling 2026-11-29): per model, historical runs to 2014 then
  the scenario; centred 20-year average (the length of the published periods) labelled by its
  middle year; first window meeting the threshold. Reported as the median model year, the
  10-90% range and the count of models reaching it, as IPCC AR6 dates warming levels. No
  single-year crossing is reported.
- Model agreement: change = mean over the future period minus mean over 1990-2010, per
  model; reported as counts of models with the same sign as the median change, with no
  qualitative label (no reviewed cutoff exists for words such as "robust").
- Fewer than 10 contributing models (about half the usual ensemble) adds an
  "indicative" note; results are not withheld for that reason.
"""

from __future__ import annotations

import math
import operator
import re
from dataclasses import dataclass, field
from typing import Any, Iterable, NamedTuple, Optional

import numpy as np
import pandas as pd

from india_resilience_tool.assistant.catalogue import SCENARIO_LABELS, column_words, selection_words
from india_resilience_tool.assistant.data import Place

DISPLAY_DECIMALS = 1
#: CHG-1344 (review B42): a ratio needs two. At one, the aridity ratio of 429 of 783 districts did not change by 2040-2060
#: (Satna "0.6 to 0.6" for 0.596 to 0.619), and places that differ were shown as equal.
RATIO_DECIMALS = 2


def decimals(units: str) -> int:
    """How many decimals a value in ``units`` is shown, ranked and compared with."""
    return RATIO_DECIMALS if units.strip().lower() == "ratio" else DISPLAY_DECIMALS


def decimals_words(units: str) -> str:
    """"1 decimal place" or "2 decimal places"."""
    n = decimals(units)
    return f"{n} decimal place{'s' if n != 1 else ''}"


#: Centred window for a threshold crossing: the length of the published periods (CHG-1040, CHG-1047).
ROLLING_YEARS = 20
#: Years before and after the labelled middle year in a centred window (pandas: y-10 .. y+9).
_WINDOW_BEFORE, _WINDOW_AFTER = ROLLING_YEARS // 2, ROLLING_YEARS // 2 - 1
HISTORICAL_LAST_YEAR = 2014
#: Below this many contributing models a result carries an "indicative" note (CHG-1040).
MIN_MODELS = 10
#: Units for which a relative (%) change is reported (CHG-1040).
RELATIVE_CHANGE_UNITS = frozenset({"days", "events", "months", "mm"})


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


def _round(value: Any, units: str = "") -> Optional[float]:
    if value is None:
        return None
    number = float(value)
    return round(number, decimals(units)) if math.isfinite(number) else None


def _relative_change_allowed(units: str) -> bool:
    return units.strip().lower() in RELATIVE_CHANGE_UNITS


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
    finite["shown"] = finite["value"].round(decimals(units))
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
    tied = (finite.loc[finite["shown"] == finite["shown"].iloc[min(limit, len(finite)) - 1], level].tolist()
            if not finite.empty and (finite["shown"] == finite["shown"].iloc[min(limit, len(finite)) - 1]).sum() > 1 else [])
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
        method=f"Ranked by {column_words(column)}; {direction} value first; ties = equal at {decimals_words(units)}.",
        coverage={"units_total": int(len(data)), "units_with_values": int(len(finite)),
                  "units_missing": int(len(missing)), "missing_examples": missing[level].head(10).tolist()},
        notes=notes,
        facts={"requested": int(limit), "returned": int(len(rows)), "tied_at_cut": tied,
               **({"selected_keys": selected[key].tolist()} if include_keys else {})},
    )


def rank_with_filter(
    frame: pd.DataFrame, column: str, filter_frame: pd.DataFrame, filter_column: str, *,
    limit: int, higher_is_worse: bool, label: str, units: str, scope_label: str,
    filter_label: str, comparator: str, threshold: float, level: str = "district", filter_units: str = "",
) -> OperationResult:
    """Filter the full district (or block, wave 3) pool by one annual indicator, then rank the qualifying places."""
    key = _require_district_keys(frame, filter_frame, level=level)
    names = ["block", "district", "state"] if level == "block" else ["district", "state"]
    filter_rows = filter_frame[[key, filter_column]].rename(columns={filter_column: "filter_value"})
    districts = frame[[key, *names, column]].merge(filter_rows, on=key, how="outer", validate="one_to_one")
    sort_values = pd.to_numeric(districts[column], errors="coerce")
    filter_values = pd.to_numeric(districts["filter_value"], errors="coerce").astype("float64")
    has_both = np.isfinite(sort_values) & np.isfinite(filter_values)
    compare = {">": operator.gt, "≥": operator.ge, "<": operator.lt, "≤": operator.le}[comparator]
    passes = compare(filter_values, threshold)
    qualifies = has_both & passes
    shown = filter_values.round(decimals(filter_units))
    districts["filter_value"] = shown.where(compare(shown, threshold) == passes, filter_values)

    filter_units = filter_units or "nights/year"  # the historical default (warm-night filters)
    filter_heading = f"{filter_label} ({filter_units})"
    days_units = "days/year" if units == "days" else units
    sort_heading = f"{label} ({days_units})"
    result = rank(districts.loc[qualifies], column, limit=limit, higher_is_worse=higher_is_worse,
                  label=label, units=days_units, scope_label=scope_label,
                  details={"filter_value": filter_heading}, level=level, include_keys=True)
    for row in result.rows:
        row[sort_heading] = row.pop("value")
    result.columns = ["rank", *names, sort_heading, filter_heading]
    total, evaluated, qualifying = len(districts), int(has_both.sum()), int(qualifies.sum())
    condition = f"{filter_label} {comparator} {str(threshold).removesuffix('.0')} {filter_units}"
    result.title += f" with {condition}"
    result.method = (f"Applied {condition} to stored values before ranking. "
                     "Displayed extra precision where rounding would change the filter outcome. "
                     f"The indicators summarize annual {level} conditions separately. {result.method}")
    result.coverage = {"units_total": total, "units_with_both": evaluated, "units_missing": total - evaluated,
                       "units_qualifying": qualifying}
    result.facts["key_finding"] = (
        f"For {scope_label}, {evaluated} of {total} published {level}s had both values. "
        f"{qualifying} met the filter ({condition})."
    )
    return result


def _require_district_keys(*masters: pd.DataFrame, level: str = "district") -> str:
    key = f"{level}_key"
    for master in masters:
        if key not in master or master[key].isna().any() or master[key].eq("").any() or master[key].duplicated().any():
            raise ValueError(f"Each {level} master needs a non-empty, unique {level} key for every row.")
    return key


_COMPARE = {">": pd.Series.gt, "≥": pd.Series.ge, "<": pd.Series.lt, "≤": pd.Series.le}


@dataclass(frozen=True)
class Condition:
    """A user-stated cutoff on one published value (CHG-1015: never chosen by code)."""

    comparator: str
    value: float

    def __post_init__(self) -> None:
        if self.comparator not in _COMPARE:
            raise ValueError(f"Unsupported comparator {self.comparator!r}")

    def meets(self, values: pd.Series) -> pd.Series:
        """Compare stored values with the cutoff; missing values never meet it."""
        return _COMPARE[self.comparator](values, self.value) & values.notna()

    def describe(self, units: str = "") -> str:
        """Readable form, e.g. "≥ 100 days"."""
        return f"{self.comparator} {self.value:g}" + (f" {units}" if units else "")


def screen_metrics(criteria: list[tuple[pd.DataFrame, str, str, Condition]], *, level: str = "district") -> OperationResult:
    """Apply every user-stated cutoff to aligned district (or block, wave 3 C-06) masters (logical AND).

    Args:
        criteria: For each metric, its master frame, value column, display heading and cutoff.
        level: "district" or "block"; block rows also carry their block name.

    A place missing any input cannot be shown to meet all criteria and is reported as
    unevaluable, never as failing or passing. Every published place is retained.
    """
    if len(criteria) < 2:
        raise ValueError("A screen needs at least two criteria")
    key = _require_district_keys(*(frame for frame, *_ in criteria), level=level)
    metadata = [key, "state", "district", *(["block"] if level == "block" else [])]
    merged: Optional[pd.DataFrame] = None
    for frame, column, heading, _ in criteria:
        part = frame[[*metadata, column]].rename(columns={column: heading})
        if merged is None:
            merged = part
            continue
        merged = merged.merge(part, on=key, how="outer", validate="one_to_one", suffixes=("", "_next"))
        for name in metadata[1:]:
            merged[name] = merged[name].combine_first(merged.pop(f"{name}_next"))
    headings = [heading for *_, heading, _ in criteria]
    values = merged[headings].apply(pd.to_numeric, errors="coerce").astype("float64")
    values = values.where(np.isfinite(values))
    evaluated = values.notna().all(axis=1)
    passes = pd.DataFrame({heading: condition.meets(values[heading]) for *_, heading, condition in criteria})
    met = passes.sum(axis=1)
    meets_all = evaluated & passes.all(axis=1)
    merged["Criteria met"] = np.where(~evaluated, "Unevaluable",
                                      met.astype(str) + f" of {len(criteria)}")
    qualifying = merged.loc[meets_all].sort_values(metadata[1:])
    near = []
    for *_, heading, condition in criteria:
        others = passes.drop(columns=heading).all(axis=1) & evaluated
        pool = values[heading].loc[others]
        for meets in (True, False):
            index = (pool.loc[condition.meets(pool) == meets] - condition.value).abs().nsmallest(1).index
            if len(index):
                i = index[0]
                near.append({**{name: merged.at[i, name] for name in metadata[1:]},
                             "indicator": heading, "value": float(pool.at[i]), "meets_cutoff": meets})
    merged["_group"] = np.select([meets_all, evaluated], [0, 1], default=2)
    merged["_met"] = -met
    merged = merged.sort_values(["_group", "_met", *metadata[1:]])
    columns = [*(["block"] if level == "block" else []), "district", "state", *headings, "Criteria met"]
    shown = merged[columns].copy()
    shown[headings] = shown[headings].apply(pd.to_numeric, errors="coerce").astype("float64").round(2)
    shown = shown.astype(object)
    names = [(f"{row['block']} block ({row['district']})" if level == "block" else f"{row['district']} ({row['state']})")
             for row in qualifying[metadata].to_dict(orient="records")]
    count = len(qualifying)
    unit = level
    finding = (f"{count} {unit}{'s' if count != 1 else ''} meet{'s' if count == 1 else ''} all "
               f"{len(criteria)} criteria" + (f": {', '.join(names[:10])}" if names else "")
               + (f", and {count - 10} more" if count > 10 else "") + ". "
               f"All inputs were available for {int(evaluated.sum())} of {len(merged)} {unit}s.")
    criteria_text = "; ".join(f"{heading} {condition.describe()}" for *_, heading, condition in criteria)
    return OperationResult(
        operation="screen",
        title=f"{level.capitalize()}s meeting every stated criterion",
        columns=columns,
        rows=shown.where(shown.notna(), None).to_dict(orient="records"),
        method=(f"Joined the published values by {level} key and applied the stated cutoffs to the stored values: "
                f"{criteria_text}. A {level} must meet all of them; a missing input makes it unevaluable. "
                "Values are displayed to two decimals."),
        coverage={"units_total": len(merged), "units_evaluated": int(evaluated.sum()),
                  "units_missing": int((~evaluated).sum()), "units_qualifying": count},
        facts={"qualifying": names, "near_cutoff": near, "key_finding": finding},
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
            unit = units.strip()
            singular = unit[:-1] if unit.endswith("s") else unit  # "1 day", "1 event", "1 mm"
            notes.append(f"Relative change not reported: the reference value is below 1 {singular}.")
    elif change is not None:
        notes.append(f"Relative change not reported for metrics in {units}; absolute change only.")
    if change is None:
        notes.append("At least one value is missing; no change computed.")
    row = {"district": place_label, label_a: _round(a, units), label_b: _round(b, units), "change": _round(change, units),
           "change (%)": _round(relative)}  # reader-facing column name (CHG-1082 phase 1)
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
        columns=["district", label_a, label_b, "change", "change (%)"],
        rows=[row],
        method=f"Change = the value for {column_words(column_b)} minus the value for {column_words(column_a)}.",
        facts={"key_finding": finding},
        notes=notes,
    )


def single_value(frame_row: pd.Series, column: str, *, label: str, units: str, place_label: str,
                 metric_label: str, blank_note: Optional[str] = None) -> OperationResult:
    """One place's published value for one selection, with no comparison (S1, CHG-1162).

    Used for a change question on a measure published only as projections (sea-level rise), whose
    values are already a change from their own reference period. A missing value is reported as
    missing, with ``blank_note`` saying why when the blank is expected (inland places for sea level).
    """
    value = pd.to_numeric(pd.Series([frame_row.get(column)]), errors="coerce").iloc[0]
    row = {"district": place_label, label: _round(value, units)}
    notes: list[str] = []
    if math.isfinite(value):
        finding = f"{metric_label} for {place_label} is {row[label]:g} {units} in {label}."
    else:
        finding = f"{metric_label} has no published value for {place_label} in {label}."
        if blank_note:
            finding += f" {place_label} is {blank_note}."
            notes.append(f"{place_label}: {blank_note}.")
    return OperationResult(
        operation="value",
        title=f"{metric_label} for {place_label} ({label})",
        columns=["district", label],
        rows=[row],
        method=f"Published value for {column_words(column)}.",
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
    rows = [{"district": r["district"], "state": r["state"], "value": _round(r["value"], units),
             "difference_from_first": _round(r["value"] - first, units) if i else None}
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
        method=f"Values for {column_words(column)}; difference = district minus the first district listed. "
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


#: Plain wording for the ``exclusion_reason`` a master row may carry (WBGT coverage gate, CHG-0668); the user plans
#: to fix the coastal coverage, after which these rows become eligible and the note disappears (CHG-1125).
EXCLUSION_WORDS = {
    "coverage_below_gate_reference_support_dominant": (
        "no value is published here because the reference data used to correct this measure does not cover enough "
        "of this area (it has no values over the sea)"),
    "coverage_below_gate_grid_gap_dominant": (
        "no value is published here because the climate-model grid does not cover enough of this area"),
}


def exclusion_note(row: Optional[pd.Series]) -> Optional[str]:
    """The plain reason a place has no value, when its master row records one; None otherwise."""
    if row is None or "exclusion_reason" not in row:
        return None
    return EXCLUSION_WORDS.get(str(row["exclusion_reason"]))


def headline_profile(rows: dict[str, Optional[pd.Series]], headlines: list[tuple[str, Any]], *, scenario: str,
                     period: str, statistic: str, baseline: tuple[str, str], place_label: str,
                     row_notes: Optional[dict[str, str]] = None,
                     blank_notes: Optional[dict[str, str]] = None,
                     future_only_notes: Optional[dict[str, str]] = None) -> OperationResult:
    """Fixed headline metrics for one place: reference value, selected future and change.

    Args:
        rows: The place's master row for each metric slug, or None when the place has none.
        headlines: (hazard, MetricEntry) pairs in display order.

    Present-day snapshots (JRC flood) show one value. Metrics without a reference-period
    value (sea level, already a change) show the future value only; with ``future_only_notes``
    the row's note says which reference the value is a change from (CHG-1231). Missing values
    stay blank, never zero.
    """
    out: list[dict[str, Any]] = []
    gaps: list[str] = []
    explained: list[str] = []
    changes: dict[str, float] = {}
    for hazard, entry in headlines:
        row = rows.get(entry.slug)
        if entry.is_snapshot:
            # A snapshot is one published value (stored as "mean"), not a model ensemble (CHG-1038).
            reference_column, future_column = None, entry.column("snapshot", "Current", "mean")
        else:
            reference_column = entry.column(*baseline, statistic)
            future_column = entry.column(scenario, period, statistic)
        def value(column: Optional[str]) -> Optional[float]:
            if row is None or column is None or column not in row:
                return None
            number = pd.to_numeric(pd.Series([row[column]]), errors="coerce").iloc[0]
            return float(number) if math.isfinite(number) else None
        reference, future = value(reference_column), value(future_column)
        if future is None and reference is None:
            reason = exclusion_note(row)
            if reason:  # a published exclusion, e.g. WBGT on the coast (CHG-1125)
                explained.append(f"{hazard}: {reason}.")
            elif blank_notes and entry.slug in blank_notes:  # an expected blank, e.g. sea level inland (CHG-1039)
                explained.append(f"{hazard}: {blank_notes[entry.slug]}.")
            else:
                gaps.append(f"{hazard} ({entry.name})")
            continue
        change = future - reference if future is not None and reference is not None else None
        if change is not None:
            changes[hazard] = change
        out.append({"hazard": hazard, "metric": entry.name, "units": entry.units,
                    "reference": _round(reference, entry.units), "future": _round(future, entry.units),
                    "change": _round(change, entry.units),
                    "note": ("present-day snapshot" if entry.is_snapshot else
                             (future_only_notes or {}).get(entry.slug, "no reference-period value")
                             if reference_column and reference is None else "")})
    notes = [f"No published value for this place: {', '.join(gaps)}."] if gaps else []
    notes += explained
    shown = {row["metric"] for row in out}
    notes += [f"{hazard}: {row_notes[entry.slug]}" for hazard, entry in headlines
              if row_notes and entry.slug in row_notes and entry.name in shown]
    rising = sorted((hazard for hazard, change in changes.items() if change > 0))
    falling = sorted((hazard for hazard, change in changes.items() if change < 0))
    finding = (f"For {place_label}, {len(out)} of {len(headlines)} headline hazards have published values."
               + (f" Values rise for {', '.join(rising)}." if rising else "")
               + (f" Values fall for {', '.join(falling)}." if falling else ""))
    return OperationResult(
        operation="profile",
        title=f"Headline climate hazards for {place_label}",
        columns=["hazard", "metric", "units", "reference", "future", "change", "note"],
        rows=out,
        method=(f"Reference = {selection_words(baseline[0], baseline[1])}; future = {selection_words(scenario, period)}; "
                f"statistic = {statistic} of the climate models. One reviewed headline metric per hazard; flood extent "
                "is a present-day snapshot."),
        coverage={"metrics_requested": len(headlines), "metrics_returned": len(out), "metrics_compared": len(changes)},
        notes=notes,
        facts={"key_finding": finding, "rising": rising, "falling": falling},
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


def threshold_crossing(models: pd.DataFrame, *, scenario: str, threshold: float, units: str, metric_label: str,
                       place_label: str, comparator: str = "≥") -> OperationResult:
    """When a district's yearly value reaches ``threshold``: per-model crossing years (CHG-1047).

    Method (user ruling 2026-11-29, following IPCC AR6 practice for warming levels and the
    per-model crossing approach of Joshi et al. 2011): for each model, join historical runs to
    2014 with the scenario from 2015, take the centred 20-year average labelled by its middle
    year (window ``y-10`` to ``y+9``), and find the first window that meets the criterion. The
    answer reports the median model year, the 10-90% range across models and how many models
    reach it. A single-year crossing is not reported: one unusual year says little about a trend.
    Crossings after the last complete window (centred on the final year minus 9) cannot be dated.
    """
    per_model: list[int] = []
    model_count = 0
    already: list[str] = []
    last_centre: Optional[int] = None
    for model_name, group in models.groupby("model"):
        series = _scenario_series(group, scenario, "value")
        if series.empty:
            continue
        model_count += 1
        centred = series.rolling(ROLLING_YEARS, min_periods=ROLLING_YEARS, center=True).mean()
        complete = centred.dropna()
        if complete.empty:
            continue
        last_centre = int(complete.index.max()) if last_centre is None else max(last_centre, int(complete.index.max()))
        year = _first_year(complete, threshold, comparator)
        if year is None:
            continue
        if year == int(complete.index.min()) and year + _WINDOW_AFTER <= HISTORICAL_LAST_YEAR:
            already.append(str(model_name))
        per_model.append(year)
    notes: list[str] = []
    if model_count and model_count < MIN_MODELS:
        notes.append(f"Only {model_count} models available; per-model results are indicative.")
    if already:
        notes.append(f"Premise check: {len(already)} of {model_count} models already meet the threshold in their "
                     "earliest historical 20-year window, so for them the crossing has no future date.")
    facts: dict[str, Any] = {"threshold": float(threshold), "comparator": comparator, "models_total": model_count,
                             "models_crossing": len(per_model), "window_years": ROLLING_YEARS,
                             "last_datable_year": last_centre}
    window_text = f"{ROLLING_YEARS}-year average"
    last_window = (f"{last_centre - _WINDOW_BEFORE}-{last_centre + _WINDOW_AFTER}" if last_centre is not None else "")
    if per_model:
        median = int(round(float(np.median(per_model))))
        p10, p90 = (int(round(float(np.percentile(per_model, q)))) for q in (10, 90))
        facts.update(crossing_year_median=median, crossing_year_p10=p10, crossing_year_p90=p90,
                     median_window=f"{median - _WINDOW_BEFORE}-{median + _WINDOW_AFTER}")
        facts["key_finding"] = (
            f"{len(per_model)} of {model_count} models reach {comparator}{threshold:g} {units} on a {window_text} by "
            f"the {last_window} window. Their median crossing is around {median} (the {facts['median_window']} "
            f"average); 10-90% of these models cross between {p10} and {p90}.")
    else:
        facts.update(crossing_year_median=None, crossing_year_p10=None, crossing_year_p90=None, median_window=None)
        facts["key_finding"] = (f"None of {model_count} models reach {comparator}{threshold:g} {units} on a "
                                f"{window_text} by the {last_window} window.")
    if per_model and len(per_model) < model_count:
        notes.append(f"{model_count - len(per_model)} of {model_count} models do not reach it by the {last_window} "
                     "window; later crossings cannot be dated because the projections end in 2100.")
    rows = [{"measure": "models reaching the threshold", "value": f"{len(per_model)} of {model_count}"},
            {"measure": "median crossing year (middle of the 20-year window)", "value": facts["crossing_year_median"]},
            {"measure": "10-90% of crossing models", "value": (f"{facts['crossing_year_p10']}-{facts['crossing_year_p90']}"
                                                               if per_model else None)},
            {"measure": "last datable window", "value": last_window or None}]
    return OperationResult(
        operation="threshold_crossing",
        title=f"{metric_label} reaching {threshold:g} {units} in {place_label} ({SCENARIO_LABELS.get(scenario, scenario)})",
        columns=["measure", "value"],
        rows=rows,
        method=(f"Per model: historical runs to {HISTORICAL_LAST_YEAR}, then {SCENARIO_LABELS.get(scenario, scenario)}; centred {window_text} "
                f"labelled by its middle year; first window meeting {comparator}{threshold:g} {units}. "
                "Median and 10-90% range across the models that cross."),
        coverage={"models_total": model_count},
        notes=notes,
        facts=facts,
    )


#: Short scenario names for table headers (the reply writes them in words; codes such as ssp585 never appear).
SCENARIO_SHORT = {"ssp245": "SSP2-4.5", "ssp585": "SSP5-8.5"}


def change_over_time(values: dict[tuple[str, str], Optional[float]], reference: Optional[float], *,
                     reference_period: str, periods: list[str], scenarios: list[str], units: str, metric_label: str,
                     place_label: str,
                     agreement: Optional[dict[tuple[str, str], tuple[int, int]]] = None,
                     focus_periods: Iterable[str] = (),
                     future_only_note: Optional[str] = None,
                     relative: bool = False) -> OperationResult:
    """One measure for one place across every published period and the chosen scenarios (CHG-1215, phase 1 B2).

    Args:
        values: The published value for each (scenario, period), None when blank.
        reference: The value for the reference period (historical runs), None when blank (sea level).
        agreement: For each (scenario, period), (models showing an increase, models with values), when the place has
            per-model yearly values.
        future_only_note: For a measure published only as future values that are already a change from the
            measure's own reference (sea level: the 1995-2014 average), the note saying so. The reference row,
            the change columns and the reference-period method wording are then left out (CHG-1231: r4b PD-06
            was told the reference was 1990-2010).
        relative: Also give each period's % change and multiple of the reference value (CHG-1267), for amounts and
            counts only (the caller decides from the measure's unit: a % change of °C is not meaningful). Computed
            from the rounded values shown, and only where the reference is above zero.
    """
    def short(scenario: str) -> str:
        return SCENARIO_SHORT.get(scenario, scenario)

    relative = relative and not future_only_note
    columns = ["period"]
    for scenario in scenarios:
        columns += [short(scenario)] + ([] if future_only_note else [f"change, {short(scenario)}"])
        if relative:
            columns += [f"% change, {short(scenario)}", f"times {reference_period}, {short(scenario)}"]
        if agreement:
            columns.append(f"models showing an increase, {short(scenario)}")
    ref = _round(reference, units) if reference is not None and math.isfinite(reference) else None
    if future_only_note:
        ref = None
    rows: list[dict[str, Any]] = ([] if future_only_note else
                                  [{"period": f"{reference_period} (reference)", **{short(s): ref for s in scenarios}}])
    missing: list[str] = []
    for period in periods:
        row: dict[str, Any] = {"period": period}
        for scenario in scenarios:
            value = values.get((scenario, period))
            value = _round(value, units) if value is not None and math.isfinite(value) else None
            row[short(scenario)] = value
            row[f"change, {short(scenario)}"] = (_round(value - ref, units) if value is not None and ref is not None
                                                 else None)
            if relative and value is not None and ref is not None and ref > 0:
                # CHG-1267 (g1q PD-03: asked whether heatwave days "double", the model computed 228 and 11 % itself
                # and the number check rightly refused both): code gives the multiple and the % change.
                row[f"% change, {short(scenario)}"] = float(round((value - ref) / ref * 100))
                row[f"times {reference_period}, {short(scenario)}"] = round(value / ref, 1)
            if value is None:
                missing.append(f"{period} under {short(scenario)}")
            if agreement:
                up, total = agreement.get((scenario, period), (None, None))
                row[f"models showing an increase, {short(scenario)}"] = f"{up} of {total}" if total else None
        rows.append(row)
    rows = [{name: row.get(name) for name in columns} for row in rows]
    notes: list[str] = [future_only_note] if future_only_note else []
    if ref is None and not future_only_note:
        notes.append(f"No published value for the {reference_period} reference, so no change is computed.")
    if missing:
        notes.append(f"No published value for {'; '.join(missing)}.")
    last = periods[-1]
    # CHG-1225: the finding speaks of the periods the user asked about ("2030 tak"), else the latest one; it used to
    # give 2060-2080 whatever was asked (persona run 3 r3c PD-03, and a live fallback on 2026-12-23).
    focus = [p for p in periods if p in set(focus_periods)] or [last]
    by_period = {row["period"]: row for row in rows}
    parts = []
    for period in focus:
        ends = [f"{by_period[period][short(s)]:g} {units} under {SCENARIO_LABELS.get(s, s)}" for s in scenarios
                if by_period.get(period, {}).get(short(s)) is not None]
        if ends:
            parts.append(f"by {period}, " + " and ".join(ends))
    if ref is not None and parts:
        finding = f"{metric_label} in {place_label}: {ref:g} {units} in {reference_period}; " + "; ".join(parts) + "."
    elif len(parts) == 1:
        finding = f"{metric_label} in {place_label} {parts[0].replace(', ', ': ', 1)}."
    elif parts:
        finding = f"{metric_label} in {place_label}: " + "; ".join(parts) + "."
    else:
        finding = f"No published future values of {metric_label} for {place_label}."
    if future_only_note:
        method = ("Each value is the published value for that period and scenario (the same statistic throughout). "
                  + future_only_note)
    else:
        method = ("Each value is the published value for that period and scenario (the same statistic of the "
                  f"climate models throughout); change = the period's value minus the {reference_period} value.")
    if relative:
        method += (f" % change = the change divided by the {reference_period} value; times {reference_period} = the "
                   f"period's value divided by the {reference_period} value (both from the values shown).")
    if agreement and not future_only_note:
        method += (" Models showing an increase: per model, the period mean minus that model's own "
                   f"{reference_period} mean; agreement between models is not a probability.")
    return OperationResult(
        operation="change_over_time",
        title=f"{metric_label} over time, {place_label}",
        columns=columns,
        rows=rows,
        method=method,
        coverage={"periods": len(periods), "scenarios": len(scenarios), "cells_missing": len(missing)},
        notes=notes,
        facts={"key_finding": finding},
    )


def _window_mean(frame: pd.DataFrame, scenario: str, start: int, end: int) -> Optional[float]:
    part = frame[(frame["scenario"] == scenario) & (frame["year"] >= start) & (frame["year"] <= end)]
    values = pd.to_numeric(part["value"], errors="coerce").dropna()
    return float(values.mean()) if not values.empty else None


def model_window_range(models: pd.DataFrame, *, scenario: str, period: str) -> Optional[tuple[float, float, int]]:
    """The lowest and highest model value for one window, and how many models (CHG-1276, for charts).

    Each model's value is its mean over the window's years, as in ``model_agreement``; models without values in the
    window are left out. None when no model has values.
    """
    p0, p1 = (int(x) for x in period.split("-"))
    values = [v for _, group in models.groupby("model")
              if (v := _window_mean(group, scenario, p0, p1)) is not None]
    if not values:
        return None
    return float(min(values)), float(max(values)), len(values)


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
    disagreeing = [f"{n} ({_round(c, units):+g})" for n, c in zip(names, changes) if sign != 0 and np.sign(c) != sign]
    if disagreeing:
        notes.append(f"Models changing in the opposite direction to the median: {', '.join(disagreeing)}.")
    facts = {"models_total": len(changes), "models_increase": increasing, "models_decrease": decreasing,
             "models_agree_with_median": agree, "agreement_share_pct": _round(100.0 * agree / len(changes)),
             "median_change": _round(median_change, units), "smallest_change": _round(min(changes), units),
             "largest_change": _round(max(changes), units)}
    rows = [{"measure": "models showing an increase", "value": increasing},
            {"measure": "models showing a decrease", "value": decreasing},
            {"measure": f"median change ({units})", "value": facts["median_change"]},
            {"measure": f"range of model changes ({units})", "value": f"{facts['smallest_change']} to {facts['largest_change']}"}]
    return OperationResult(
        operation="model_agreement",
        title=f"Do models agree? {metric_label}, {place_label}, {selection_words(scenario, period)} vs {baseline_period}",
        columns=["measure", "value"],
        rows=rows,
        method=(f"Per model: mean {f0}-{f1} ({SCENARIO_LABELS.get(scenario, scenario)}) minus mean {b0}-{b1} (historical runs). "
                "Agreement = share of models with the same sign as the median change. "
                "Agreement between models is not a probability."),
        coverage={"models_total": len(changes)},
        notes=notes,
        facts=facts,
    )


def relative_change_allowed(units: str) -> bool:
    """Whether a relative (percent) change is reported for metrics in these units."""
    return _relative_change_allowed(units)


def period_model_means(annual: pd.DataFrame, key: str, scenario: str, period: str) -> pd.Series:
    """Each model's average over a period, only where every year is present (indexed by place key and model)."""
    return _complete_model_means(annual, key, scenario, period)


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
                            limit: int, highest_first: bool, units: str = "") -> dict[str, Any]:
    """Count model-level shortlist appearances on the comparable candidate set."""
    models = len(common.columns)
    compared = len(common)
    result = {"models": models, "units_comparable": compared, "units_ranked": candidates}
    if models < 2 or compared <= limit:
        return result
    included = common.round(decimals(units)).rank(axis=0, method="min", ascending=not highest_first).le(limit)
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
    key = places[0].key_column if places else "district_key"  # blocks compare on block keys (gap fix 3)
    subset = annual.loc[annual[key].isin(keys) & annual["model"].notna()]
    levels = _complete_model_means(subset, key, scenario, period).unstack("model")
    return levels.reindex(keys).dropna(axis=1)


def _adverse_model_shortlists(changes: pd.DataFrame, limit: int, higher_is_worse: bool, units: str = "") -> pd.DataFrame:
    signed = changes if higher_is_worse else -changes
    rounded = signed.round(decimals(units))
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
        example = names[leaders[0]].name if len(leaders) else None
        unanimous = set(counts.index[counts.eq(len(models))])
        shared &= unanimous
        rows.append(dict(zip(columns, (label, example, int(counts.max()), int(counts.gt(0).sum()), len(unanimous)))))
    return OperationResult(
        "spatial_agreement", f"Model shortlist agreement across hazards for {scope}", columns, rows,
        (f"Each model's mean for {selection_words(scenario, period)} minus {baseline_period} (historical model runs). "
         f"Each model selects up to {limit} districts on each indicator, including ties at one decimal place. "
         "Selection uses adverse changes only. Model counts describe this set of climate models."),
        coverage={"units_total": len(names), "units_comparable": len(keys), "models_used": len(models)},
        facts={"all_models_all_indicators": sorted(names[key].name for key in shared)},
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
        (f"Mean annual value in {selection_words(scenario, period)} minus {baseline_period} (historical model runs) "
         "in each model. "
         "Require every year in both periods and use the same eligible district set in each model. "
         f"Each model selects up to {limit} districts with the largest {direction}, including cutoff ties at "
         f"{decimals_words(units)}. List districts by model count, then median change in the adverse "
         "direction, then name. Model shares describe this ensemble and do not estimate probabilities."),
        coverage=coverage,
    )
    if models_used < 2 or len(common) < 2:
        result.facts["status"] = "insufficient"
        return result
    if models_used < MIN_MODELS:
        result.notes.append(f"Only {models_used} models had paired data. Treat their agreement as indicative.")
    included = _adverse_model_shortlists(common, limit, higher_is_worse, units).sum(axis=1)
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
                           _round(row["median"], units), _round(row["min"], units), _round(row["max"], units))))
        for _, row in ordered.head(limit).iterrows()
    ]
    return result


def screen_model_membership(per_metric: list[tuple[pd.DataFrame, "Condition"]], qualifying: list[str]) -> dict[str, Any]:
    """How many models put each qualifying place through every condition (stability of a screen, wave 3 C-06).

    Args:
        per_metric: For each condition, a place-by-model frame of period means (index place key) and the cutoff.
        qualifying: Keys that meet every condition on the published median.

    Only models with a value for every condition are used; the counts describe this ensemble, not probabilities.
    """
    if not per_metric:
        return {}
    models = set(per_metric[0][0].columns)
    for frame, _ in per_metric[1:]:
        models &= set(frame.columns)
    models = sorted(models)
    if not models:
        return {}
    passes = None
    for frame, condition in per_metric:
        meets = frame[models].apply(condition.meets)
        passes = meets if passes is None else (passes & meets.reindex(passes.index).fillna(False))
    counts = passes.sum(axis=1) if passes is not None else pd.Series(dtype=int)
    selected = {str(key): int(counts.get(key, 0)) for key in qualifying}
    return {"models": len(models), "selected_model_counts": selected,
            "shortlisted_comparable": len(selected),
            "shortlisted_in_every_model": sum(v == len(models) for v in selected.values())}
