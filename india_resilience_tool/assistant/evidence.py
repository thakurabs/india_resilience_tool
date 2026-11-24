"""Reviewed sources for questions about published indicators and heat-health planning."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from india_resilience_tool.assistant.catalogue import MetricEntry
from india_resilience_tool.assistant.context import metric_named

_METHOD_QUESTION = re.compile(
    r"\b(?:methodology|formula|how (?:is|are|was|were|do|does|did)[^?\n]*\b(?:built|calculat\w*|comput\w*)|"
    r"(?:which|what) (?:inputs?|weights?))\b", re.IGNORECASE)
_COMPOSITE = re.compile(r"\b(?:heat[- ]risk (?:index|score)|composite (?:heat[- ])?(?:risk|index))\b", re.IGNORECASE)
_OTHER_METHOD = re.compile(r"\b(?:cravis|ceew|wbgt|wet bulb|wet-bulb|apparent temperature)\b", re.IGNORECASE)
_EXTERNAL_INDEX = re.compile(r"\b(?:cravis|kravis|gravis|ceew|external|another (?:source|tool|platform))\b", re.I)
_RESULT_REFERENCE = re.compile(r"\b(?:this|that)\b|\b(?:your|previous|above) "
                               r"(?:result|figure|value|number|ranking|calculation)\b", re.I)
DISTRICT_HEAT_PLANNING = re.compile(
    r"\b(?:heat(?:[- ]related)? (?:deaths?|illness(?:es)?|mortality)|heat[- ]health|heat action plan)\b",
    re.IGNORECASE)
PUBLIC_AUTHORITY = re.compile(
    r"\b(?:district (?:administration|authorit(?:y|ies)|officials?|health department)|disaster management authority|"
    r"local (?:government|authorit(?:y|ies))|municipal(?:ity| corporation| government))\b", re.IGNORECASE)

_GUIDE = "IRT Technical Guidance Note, `docs/technical_guidance_note.md`"
_NASA = "[NASA NEX-GDDP-CMIP6](https://www.nccs.nasa.gov/data-collections/nex-gddp-cmip6/)"
_NCDC = "[NCDC National Action Plan on Heat Related Illnesses (2021)](https://ncdc.mohfw.gov.in/uploads/pdf/heat12.pdf)"
_SACHET = "[NDMA SACHET alert service](https://sachet.ndma.gov.in/About)"
_PREVENTION = ("[NCDC public advisory on extreme heat, May 2026]"
               "(https://www.ncdc.mohfw.gov.in/uploads/pdf/heat2.pdf)")
_MAHARASHTRA = ("[Maharashtra State Heat Action Plan 2024]"
                "(https://sdma.maharashtra.gov.in/en/heat-wave-action-plan/)")
_NAGPUR_HISTORY = ("[Maharashtra State Action Plan on Climate Change and Human Health, chapter 7]"
                   "(https://ncdc.mohfw.gov.in/wp-content/uploads/2025/01/17_SAPCCHH_Maharashtra_21-10-24.pdf)")
_CUTTACK_ORDER = ("[Cuttack District Collector's order of 19 April 2026]"
                  "(https://cuttack.odisha.gov.in/sites/default/files/2026-04/Default%20folder.pdf)")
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


def is_method_question(question: str) -> bool:
    """Check whether a request asks how an indicator was calculated."""
    return bool(_METHOD_QUESTION.search(question))


def is_result_method_followup(question: str) -> bool:
    """Recognize a methodology question referring to the preceding result."""
    return is_method_question(question) and bool(_RESULT_REFERENCE.search(question))


def indicator_method(question: str, catalogue: dict[str, MetricEntry], *,
                     bundle_manifest: Optional[Path] = None) -> Optional[tuple[str, list[str]]]:
    """Return reviewed calculation details for clearly requested published measures."""
    if not is_method_question(question):
        return None
    named = [slug for slug, entry in catalogue.items() if metric_named(question, entry.label, slug)]
    if _COMPOSITE.search(question) and _EXTERNAL_INDEX.search(question):
        return ("For that external score, share the exact index title, release, or methodology link. "
                "The source should identify its input indicators, how they are put on a common scale, "
                "how weights are assigned, and how the components are combined.", [])
    composite = bool(_COMPOSITE.search(question) and not _OTHER_METHOD.search(question))
    if not composite and (len(named) != 1 or named[0] not in _METHODS):
        return None
    parts = []
    if composite:
        parts.append("IRT has no approved composite heat-risk index. It publishes separate physical indicators. "
                     "There are no approved component weights or composite input list. If you mean a score "
                     "from another source, share the index title or methodology link.")
    measures = named or [slug for slug in ("txge35_extreme_heat_days",) if slug in catalogue]
    records = [(catalogue[slug], _METHODS[slug]) for slug in measures if slug in _METHODS]
    sections = dict.fromkeys(record.section for _, record in records)
    parts.extend(f"**{metric.label}**\n\nInput series are {record.inputs}. {record.calculation} "
                 f"For illustration, {record.example[0].lower() + record.example[1:]}"
                 for metric, record in records)
    if sections:
        parts.append("District values use physical area overlap to average grid-cell results. Period means summarize "
                     "annual values for each model. A published ensemble mean weights available models equally. "
                     "When IRT calculates an ensemble median, each eligible model contributes one value. "
                     "These are spatial and model aggregation rules for climate-model outputs.")
    citations = [f"{_GUIDE}, §§2 and 4" + (f" and {', '.join(sections)}." if sections else "."),
                 f"Climate projection source — {_NASA}."]
    if bundle_manifest and bundle_manifest.is_file():
        try:
            release = json.loads(bundle_manifest.read_text(encoding="utf-8"))
            version = release.get("artifact_version")
            if type(version) is int:
                citations.append(f"Published bundle schema version {version}.")
            signature = release.get("shade_method_signature")
            if any("wbgt_" in slug for slug in measures) and isinstance(signature, str):
                citations.append(f"Published shade method signature `{signature}`.")
        except (OSError, ValueError, AttributeError):
            citations.append("The published bundle version could not be read.")
    return "\n\n".join(parts), citations


def district_heat_guidance(place_label: str, state: str) -> str:
    """Provide proposed district actions and identify the scope of reviewed official records."""
    sections = [
        f"**Heat-health planning for {place_label}**",
        f"1. **Activate the response when official alerts arrive.** Have the district emergency operations team "
        f"relay alerts and track acknowledgements from clinics, local bodies and outreach teams. {_SACHET}",
        f"2. **Reduce exposure during hot hours.** Have labour officers and local bodies work with employers to "
        f"move strenuous work to cooler hours and provide water, shade and rest. Track the share of priority "
        f"worksites checked for these measures during alerts. {_PREVENTION}",
        f"3. **Prepare facilities before the hot season.** Have the district health team confirm cooling supplies, "
        f"trained staff, dedicated reception capacity and ambulance referrals. Track facility readiness and "
        f"review heat illness reports and suspected deaths during alerts. {_NCDC}",
    ]
    if state == "Maharashtra":
        sections.append(f"Maharashtra's 2024 plan gives the district and municipal teams a framework for warnings, "
                        f"cooling centres and hospital readiness. {_MAHARASHTRA}")
    if place_label == "Nagpur, Maharashtra":
        sections.append(f"The state health plan records that Nagpur Municipal Corporation updated its city plan in "
                        f"2019. Check current ward coverage and the district rollout with the responsible offices. "
                        f"{_NAGPUR_HISTORY}")
    if place_label == "Cuttack, Odisha":
        sections.append(f"An April 2026 district order directed schools and Anganwadi centres to adjust hours and "
                        f"provide safe drinking water during that episode. Confirm the current order before using "
                        f"that schedule. {_CUTTACK_ORDER}")
    sections.append("IRT's modeled indicators provide long-term planning context. They cannot estimate heat "
                    "deaths, verify local implementation, or show which interventions are most effective locally. "
                    "The progress measures above are proposed for local tracking.")
    return "\n\n".join(sections)
