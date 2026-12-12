"""Reviewed sources for questions about published indicators, and pointers for declined advice."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from india_resilience_tool.assistant.catalogue import MetricEntry
from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG

_GUIDE = "IRT Technical Guidance Note, `docs/technical_guidance_note.md`"
_NASA = "[NASA NEX-GDDP-CMIP6](https://www.nccs.nasa.gov/data-collections/nex-gddp-cmip6/)"
_NCDC = "[NCDC National Action Plan on Heat Related Illnesses (2021)](https://ncdc.mohfw.gov.in/uploads/pdf/heat12.pdf)"
#: Pointers attached to declined advice questions (D3 option A). They name official
#: sources without summarising their recommendations.
ADVICE_POINTERS = (f"For actions and responsibilities, consult the official plans: the {_NCDC}, and the heat action "
                   "plan published by your state or district disaster management authority. "
                   "I do not summarise their recommendations.")


@dataclass(frozen=True)
class IndicatorMethod:
    """Documented inputs, calculation and a small illustration of one indicator."""

    inputs: str
    calculation: str
    example: str
    section: str


_SHADE_INPUTS = "daily maximum and mean air temperature, daily specific humidity, elevation"
_SHADE_METHOD = ("Estimate wet-bulb and globe temperature for sheltered conditions. The shaded formula is "
                 "0.7 × wet-bulb + 0.2 × globe + 0.1 × air temperature. "
                 "IRT corrects shaded estimates using 1985–2014 UHE-Daily as the calibration reference.")
_WET_BULB = "Estimate daily wet-bulb temperature from daily mean air temperature and relative humidity using the Stull approximation."
_METHODS = {
    "txge35_extreme_heat_days": IndicatorMethod(
        "daily maximum air temperature (tasmax)", "Count grid-cell days with Tmax ≥35°C in each year.",
        "Maxima of 34, 35 and 37°C give two qualifying days.", "§5.1"),
    "txge30_hot_days": IndicatorMethod(
        "daily maximum air temperature (tasmax)", "Count grid-cell days with Tmax ≥30°C in each year.",
        "Maxima of 28, 30 and 31°C give two qualifying days.", "§5.1"),
    "txx_annual_max": IndicatorMethod(
        "daily maximum air temperature (tasmax)", "Take the highest daily maximum per grid cell and year.",
        "Maxima of 33, 36 and 35°C give a maximum of 36°C.", "§5.1"),
    "tx90p_hot_days_pct": IndicatorMethod(
        "daily maximum air temperature and a calendar-day historical percentile",
        "Report the annual percentage of days strictly above the local 90th-percentile threshold for their calendar day.",
        "Two exceedances in ten evaluated days give 20%.", "§5.1"),
    "tasmin_tropical_nights_gt25": IndicatorMethod(
        "daily minimum air temperature (tasmin)", "Count grid-cell days with Tmin strictly above 25°C in each year.",
        "Minima of 24, 25 and 26°C give one qualifying night.", "§5.1"),
    "hwfi_tmean_90p": IndicatorMethod(
        "daily mean air temperature and a calendar-day historical percentile",
        "Count days in runs of at least five days strictly above the local calendar-day 90th percentile.",
        "A qualifying six-day spell contributes six days.", "§5.1"),
    "tas_summer_mean": IndicatorMethod(
        "daily mean air temperature (tas)", "Average March–May daily means.",
        "Values of 30 and 34°C average to 32°C.", "§5.1"),
    "twb_days_ge_28": IndicatorMethod(
        "daily mean air temperature (tas) and relative humidity (hurs)",
        _WET_BULB + " Count grid-cell days with estimated wet-bulb temperature ≥28°C.",
        "Wet-bulb estimates of 27, 28 and 29°C give two qualifying days.", "§5.4.1"),
    "twb_summer_mean": IndicatorMethod(
        "daily mean air temperature (tas) and relative humidity (hurs)",
        _WET_BULB + " Average the daily estimates over March–May.",
        "Daily estimates of 24 and 26°C average to 25°C.", "§5.4.1"),
    "twb_annual_max": IndicatorMethod(
        "daily mean air temperature (tas) and relative humidity (hurs)",
        _WET_BULB + " Take the annual maximum of those daily estimates.",
        "Daily estimates of 25 and 28°C have a maximum of 28°C.", "§5.4.1"),
    "wbgt_shade_stull_days_ge_30": IndicatorMethod(
        _SHADE_INPUTS, _SHADE_METHOD + " Count grid-cell days with corrected shaded WBGT ≥30°C.",
        "Corrected shaded estimates of 29, 30 and 31°C give two qualifying days.", "§5.4.2"),
    "wbgt_outdoor_route_b_days_ge_30": IndicatorMethod(
        _SHADE_INPUTS + ", solar radiation (rsds) and wind speed (sfcWind)",
        _SHADE_METHOD + " Route B adds a radiation-and-wind adjustment to the corrected shaded estimate. "
        "Count grid-cell days with outdoor WBGT ≥30°C.",
        "Outdoor estimates of 29, 30 and 31°C give two qualifying days.", "§§5.4.2–5.4.4"),
    "pr_max_5day_precip": IndicatorMethod(
        "daily precipitation (pr)", "Take the largest rolling five-day total per grid cell and year.",
        "A window of 10 mm/day for five days totals 50 mm.", "§5.2"),
    "spi3_count_months_lt_minus1": IndicatorMethod(
        "monthly precipitation totals on a three-month window and the historical reference distribution",
        "Count months in each year when grid-cell SPI-3 is below −1.",
        "SPI-3 values of −1.2, −1.0 and −0.8 give one qualifying month.", "§5.3"),
}


_EXTERNAL_INDEX = ("For an index from another organisation, share its exact title, release or methodology link. "
                   "That source should identify its input indicators, how they are put on a common scale, how "
                   "weights are assigned, and how the components are combined.")


def indicator_method(slugs: list[str], catalogue: dict[str, MetricEntry], *, subject: str = "published_metric",
                     bundle_manifest: Optional[Path] = None) -> tuple[str, list[str]]:
    """Calculation details for published metrics, or what IRT can say about a composite or external index.

    Args:
        slugs: Published metrics whose calculation is asked about (``subject="published_metric"``).
        subject: ``published_metric``, ``composite_index`` (an overall IRT score; none exists) or
            ``external_source`` (another organisation's index; ask for its source).
    """
    if subject == "external_source":
        return ("IRT does not hold the methodology of indices published by other organisations. "
                + _EXTERNAL_INDEX, [])
    if subject == "composite_index" or not slugs:
        return ("IRT has no approved composite index: it publishes separate physical indicators, with no "
                "component weights or composite input list. " + _EXTERNAL_INDEX, [])
    parts, sections, labels = [], [], []
    for slug in slugs:
        metric, record = catalogue.get(slug), _METHODS.get(slug)
        if metric is None:
            continue
        # The web tool's coded label goes to the method notes, not the visible text (user decision 2026-12-10).
        labels.append(f"{metric.name} is called {metric.label} in the web tool.")
        if record is not None:
            sections.append(record.section)
            parts.append(f"**{metric.name}**\n\nInput series are {record.inputs}. {record.calculation} "
                         f"For illustration, {record.example[0].lower() + record.example[1:]}")
        else:
            card = CARDS_BY_SLUG.get(slug)
            summary = card.measures if card else metric.description
            parts.append(f"**{metric.name}**\n\n{summary} {metric.description} "
                         "IRT has no worked calculation record for this indicator yet.")
    parts.append("District values use physical area overlap to average grid-cell results. Period means summarize "
                 "annual values for each model. A published ensemble mean weights available models equally. "
                 "When IRT calculates an ensemble median, each eligible model contributes one value. "
                 "These are spatial and model aggregation rules for climate-model outputs.")
    unique = list(dict.fromkeys(sections))
    citations = labels + [f"{_GUIDE}, §§2 and 4" + (f" and {', '.join(unique)}." if unique else "."),
                 f"Climate projection source — {_NASA}."]
    if bundle_manifest and bundle_manifest.is_file():
        try:
            release = json.loads(bundle_manifest.read_text(encoding="utf-8"))
            version = release.get("artifact_version")
            if type(version) is int:
                citations.append(f"Published bundle schema version {version}.")
            signature = release.get("shade_method_signature")
            if any("wbgt_" in slug for slug in slugs) and isinstance(signature, str):
                citations.append(f"Published shade method signature `{signature}`.")
        except (OSError, ValueError, AttributeError):
            citations.append("The published bundle version could not be read.")
    return "\n\n".join(parts), citations
