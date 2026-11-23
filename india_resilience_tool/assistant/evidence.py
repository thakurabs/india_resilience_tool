"""Reviewed sources for questions about published indicators and heat-health planning."""

from __future__ import annotations

import re
from typing import Optional

from india_resilience_tool.assistant.catalogue import MetricEntry
from india_resilience_tool.assistant.context import metric_named

_METHOD_QUESTION = re.compile(
    r"\b(?:methodology|formula|how (?:is|are|do|does)[^?\n]*\b(?:built|calculat\w*|comput\w*)|"
    r"(?:which|what) (?:inputs?|weights?))\b", re.IGNORECASE)
_COMPOSITE = re.compile(r"\b(?:heat[- ]risk (?:index|score)|composite (?:heat[- ])?(?:risk|index))\b", re.IGNORECASE)
_OTHER_METHOD = re.compile(r"\b(?:cravis|ceew|wbgt|wet bulb|wet-bulb|apparent temperature)\b", re.IGNORECASE)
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
_MAHARASHTRA = ("[Maharashtra State Action Plan on Climate Change and Human Health, v2, Table 17]"
                "(https://ncdc.mohfw.gov.in/wp-content/uploads/2024/05/6-Maharashtra-SAPCCHH-Version-2.pdf)")
_METHODS = {
    "txge35_extreme_heat_days": (
        "Count days in each year when the grid cell's daily maximum temperature is at least 35°C.", "§5.1"),
    "txge30_hot_days": (
        "Count days in each year when the grid cell's daily maximum temperature is at least 30°C.", "§5.1"),
    "txx_annual_max": (
        "Take the highest daily maximum temperature in each grid cell for the year.", "§5.1"),
    "tasmin_tropical_nights_gt25": (
        "Count days in each year when the grid cell's daily minimum temperature exceeds 25°C.", "§5.1"),
    "wbgt_outdoor_route_b_days_ge_30": (
        "Count days on which the outdoor WBGT estimate for the grid cell reaches at least 30°C.", "§5.4"),
    "pr_max_5day_precip": (
        "Take the largest rolling five-day precipitation total for the year at each grid cell.", "§5.2"),
    "spi3_count_months_lt_minus1": (
        "Count months in each year when the grid cell's three-month Standardized Precipitation Index is below −1.",
        "§5.3"),
}


def indicator_method(question: str, catalogue: dict[str, MetricEntry]) -> Optional[tuple[str, list[str]]]:
    """Return reviewed calculation details for clearly requested published measures."""
    if not _METHOD_QUESTION.search(question):
        return None
    named = [slug for slug, entry in catalogue.items() if metric_named(question, entry.label, slug)]
    composite = bool(_COMPOSITE.search(question) and not _OTHER_METHOD.search(question))
    if not composite and (len(named) != 1 or named[0] not in _METHODS):
        return None
    parts = []
    if composite:
        parts.append("IRT has no approved composite heat-risk index. It publishes separate physical indicators. "
                     "There are no approved component weights or composite input list.")
    measures = named or [slug for slug in ("txge35_extreme_heat_days", "tasmin_tropical_nights_gt25")
                         if slug in catalogue]
    sections = dict.fromkeys(_METHODS[slug][1] for slug in measures if slug in _METHODS)
    parts.extend(f"- **{catalogue[slug].label}.** {_METHODS[slug][0]}" for slug in measures if slug in _METHODS)
    if sections:
        parts.append("District values use physical area overlap to average grid-cell results. Period means summarize "
                     "annual values for each model. The ensemble mean weights the available models equally.")
    citations = [f"{_GUIDE}, §§2 and 4" + (f" and {', '.join(sections)}." if sections else "."),
                 f"Climate projection source — {_NASA}."]
    return "\n\n".join(parts), citations


def district_heat_guidance(place_label: str, state: str) -> str:
    """Summarize cited public-administration actions and their application to a district."""
    sections = [
        f"**Heat-health planning for {place_label}**",
        f"1. **Act on official warnings.** Assign a district lead to relay official heat alerts to clinics, emergency "
        f"responders and community outreach teams, and use the alert level to activate the local plan. {_SACHET}",
        f"2. **Prepare for a surge.** Before hot weather, check that primary health facilities and hospitals "
        f"can receive heat-illness cases. Confirm trained staff, cooling supplies, dedicated capacity, and ambulance "
        f"referral arrangements. {_NCDC}",
        f"3. **Check who is reached.** Plan outreach to exposed communities during alerts. Review district "
        f"reports of heat illness and investigate suspected heatstroke deaths with the district health team. {_NCDC}",
    ]
    if state == "Maharashtra":
        sections.append(f"The state plan also lists priority districts using reported illness data for 2011–2022. "
                        f"Use local surveillance and the district plan to verify current priorities. {_MAHARASHTRA}")
    sections.append("IRT's modeled indicators provide long-term planning context. They cannot estimate heat "
                    "deaths, verify local implementation, or show which interventions are most effective locally.")
    return "\n\n".join(sections)
