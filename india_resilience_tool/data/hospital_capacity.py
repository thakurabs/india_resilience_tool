"""Read aggregate, source-attributed hospital bed demand and capacity projections."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from math import isfinite
from pathlib import Path

import pandas as pd


@dataclass(frozen=True)
class BedShortfallData:
    """Complete-period indicators by district and their source and scenario."""

    indicators: pd.DataFrame
    scenario: str
    start: date
    end: date
    as_of: date
    source: str
    method: str


def read_bed_shortfalls(
    path: Path, *, district_keys: set[str], window: tuple[date, date] | None = None,
) -> BedShortfallData:
    """Reduce a sourced catchment forecast to district peak beds and unmet bed-days.

    A district needs all listed catchments on every selected date. Missing rows or
    null inputs leave that district unevaluable. Surplus beds in one catchment do
    not cancel a deficit in another. Only aggregate inputs enter the contract.
    """
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or payload.get("schema_version") != 1:
        raise ValueError("Unsupported hospital forecast schema")
    source, method, scenario = (payload[key] for key in ("source", "method", "scenario"))
    if not all(isinstance(value, str) and value.strip() for value in (source, method, scenario)):
        raise ValueError("The hospital forecast needs a source, upstream method and named scenario")
    begin, finish, as_of = (date.fromisoformat(payload[key]) for key in ("start_date", "end_date", "as_of"))
    start, end = window or (begin, finish)
    if not begin <= start <= end <= finish:
        raise ValueError("Requested dates are outside the published hospital forecast window")
    catchments = payload["catchments"]
    if (not isinstance(catchments, dict) or not catchments
            or any(not catchment or not isinstance(district, str) or not district
                   for catchment, district in catchments.items())):
        raise ValueError("The hospital forecast needs a catchment-to-district inventory")
    selected = {key: district for key, district in catchments.items() if district in district_keys}
    rows = []
    seen: set[tuple[str, date]] = set()
    if not isinstance(payload["daily"], list):
        raise ValueError("The hospital forecast needs a list of daily catchment observations")
    for record in payload["daily"]:
        key = record["catchment"]
        if key not in catchments:
            raise ValueError("A forecast row names a catchment missing from the inventory")
        if key not in selected:
            continue
        day = date.fromisoformat(record["date"])
        if not start <= day <= end:
            continue
        if (key, day) in seen:
            raise ValueError("The hospital forecast contains duplicate catchment dates")
        seen.add((key, day))
        demand, capacity = record["expected_occupied_beds"], record["staffed_beds"]
        for value in (demand, capacity):
            if value is not None and (type(value) not in (int, float) or not isfinite(value) or value < 0):
                raise ValueError("Expected occupied beds and staffed beds must be finite, nonnegative counts or null")
        if demand is not None and capacity is not None:
            rows.append((key, selected[key], day, max(demand - capacity, 0)))
    daily = pd.DataFrame(rows, columns=["catchment", "district_key", "date", "deficit"])
    days = (end - start).days + 1
    complete_catchments = set(daily.groupby("catchment").size().loc[lambda counts: counts.eq(days)].index)
    incomplete_districts = {district for key, district in selected.items() if key not in complete_catchments}
    comparable = daily.loc[~daily["district_key"].isin(incomplete_districts)]
    indicators = (comparable.groupby(["district_key", "date"]).deficit.sum()
                  .groupby(level="district_key").agg(peak_beds="max", unmet_bed_days="sum").reset_index())
    return BedShortfallData(indicators, scenario, start, end, as_of, source, method)
