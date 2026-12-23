"""Reviewed "About IRT" text and method facts for the N2 ``explain_term`` tool (phase 1 B4, CHG-1222).

The wording is fixed here and approved by the user on 2026-12-23 (draft and sources:
``assistant/about_irt_draft.md``). The model picks a record and words its reply from it; it never explains IRT or
its method from memory. Method facts cite the live Technical Guidance Note (the final version, published at
``TGN_URL``), which the user named the method source on 2026-12-23. Four reviewed terms of C-14a
(``terms.TERMS``: scenarios, periods, baseline, downscaling) are reused unchanged; the C-14a "ensemble" term is
replaced here by the approved F2 wording.
"""

from __future__ import annotations

from dataclasses import dataclass

from india_resilience_tool.assistant.loop import DECLINE_REASONS
from india_resilience_tool.assistant.terms import TERMS

TGN_URL = "irt.resilience.org.in/technical-documentation"


@dataclass(frozen=True)
class Record:
    """One reviewed explanation: label, text, and the Technical Guidance Note sections it comes from."""

    label: str
    text: str
    sections: tuple[str, ...] = ()

    def citation(self) -> str:
        """The approved citation form (user, 2026-12-23), or '' for a record with no note sections."""
        if not self.sections:
            return ""
        marks = ", ".join(f"§{s}" if s[0].isdigit() else s for s in self.sections)
        return f"IRT's Technical Guidance Note, {marks} ({TGN_URL})"


#: 1a: what the assistant says when asked what IRT is or who made it (user: only this paragraph by default).
ABOUT = Record(
    "About IRT",
    "The India Resilience Tool (IRT) was developed in-house by the Foundation for Resilience Actions (FRA) and "
    "launched on 9 December 2026 at the Climate Conclave session of Invest Telangana by the Deputy Chief Minister "
    "of Telangana, Shri Mallu Bhatti Vikramarka. It shows how climate hazards may change across India, for every "
    "state and union territory (36), district (784) and block (7,137). It publishes 60 measures of heat, humid heat "
    "and heat stress at work, cold, rain, drought, river flooding and sea level.")

RECORDS: dict[str, Record] = {
    "about": ABOUT,
    # User 2026-12-23: "it is definitely not a government tool ... it should say developed in house by FRA".
    "official": Record(
        "Is IRT a government tool?",
        "IRT is not a government tool. It was developed in-house by the Foundation for Resilience Actions (FRA)."),
    "about_data": Record(
        "Where IRT's data comes from",
        "Most measures come from 24 global climate models (CMIP6), in NASA's downscaled version (NEX-GDDP-CMIP6) on a "
        "0.25° grid. IRT calculates each measure on that grid and averages it over each district or block, weighted "
        "by area. Values are given for 1990-2010, the models' simulation of those years, which is the reference, and "
        "for 2020-2040, 2040-2060 and 2060-2080 under two futures: intermediate emissions (SSP2-4.5) and very high "
        "emissions (SSP5-8.5). River flooding is a present-day map of a 1-in-100-year river flood from the European "
        "Commission's Joint Research Centre, with no future scenarios. Relative sea-level change comes from the "
        "IPCC's Sixth Assessment Report and covers coastal districts and blocks only.",
        ("2.1", "2.2", "2.3", "2.4", "2.5", "4.2")),
    "about_limits": Record(
        "What IRT is not",
        "IRT describes hazards: physical conditions such as hot days, heavy rain or dry spells. It is not a risk "
        "score: it does not include who or what is exposed, how vulnerable they are, or likely losses. Values are "
        "model estimates of average conditions over 21 years, not observed weather and not a forecast for any "
        "particular year.",
        ("1", "4.3")),
    "standard_choices": Record(
        "IRT's standard choices",
        "When the user does not choose, IRT shows intermediate emissions (SSP2-4.5), 2040-2060 and the median of the "
        "climate models, and says so under the answer."),
    "models": Record(
        "Median of the climate models",
        "For each place, scenario and period, IRT takes the middle value of the climate models' results; half the "
        "models give a higher value and half a lower one. Models without a valid value are left out, so the number "
        "of models behind a value can be fewer than 24 for some measures; IRT's Technical Guidance Note gives the "
        "details (§4.3; aridity §5.3.2; workplace heat stress §5.4.4).",
        ("4.3", "5.3.2", "5.4.4")),
    "thresholds": Record(
        "Reference period for thresholds",
        "Measures that count days or rain above a local threshold (very hot days and nights, warm and cold spells, "
        "heatwave measures, very wet and extremely wet days) set that threshold from each place's own 1990-2010 "
        "climate in the models, so 'unusually hot' means hot for that place and time of year.",
        ("5.1", "5.2")),
    "spi": Record(
        "SPI fitting period",
        "The Standardised Precipitation Index compares each month's rainfall with a gamma distribution fitted, for "
        "each calendar month and timescale (3, 6 or 12 months), on the 1990-2010 baseline; the fitted distribution "
        "is kept unchanged for the future periods. This is published.",
        ("5.3.3", "A.3")),
    "wbgt": Record(
        "Workplace heat stress (WBGT)",
        "Shaded WBGT follows CarbonPlan's method from daily climate data (air temperature as radiant temperature, "
        "wind fixed at 0.5 m/s), corrected against the UHE-Daily reference over 1985-2014; outdoor (sun) WBGT adds a "
        "sunlight-and-wind adjustment. Both estimate the daily peak, not an hourly calculation.",
        ("5.4.2", "5.4.3")),
    "place_values": Record(
        "District and block values",
        "A value is the area-weighted average of the 0.25° grid cells over the district or block. Places inside one "
        "block share its values. A block may overlap only a few grid cells, and neighbouring blocks inside the same "
        "cell get identical values. Block boundaries are the LGD block set (via bharatlas); districts are merged "
        "from their blocks.",
        ("3.3", "4.2")),
    "river_flood": Record(
        "River flooding",
        "Flood depth (metres) and flood extent for a 1-in-100-year river flood, modelled for the present day "
        "(CEMS-GloFAS v2.1). Not an observed flood, and not available for future periods or scenarios.",
        ("2.4", "5.5")),
    "sea_level": Record(
        "Relative sea-level change",
        "IPCC AR6 regional projections of relative sea-level change, that is change relative to the local land "
        "surface (medium confidence, the median projection), in millimetres against the 1995-2014 average, for "
        "SSP2-4.5 and SSP5-8.5. The future periods use single years, not averages: 2030, 2050 and 2070 for "
        "2020-2040, 2040-2060 and 2060-2080. Values are estimated along the coastline of each coastal district or "
        "block; units without a coastline have none. 200 mm means relative sea level 20 cm above the 1995-2014 "
        "average. It is not a flood depth and does not show which land would be under water.",
        ("2.2", "2.5", "5.6", "A.7")),
    "not_published": Record(
        "What IRT does not publish",
        "No overall or combined risk score, no observed weather records, no groundwater or water-supply measures, "
        "no landslide measure, no values below block level, and no years after 2080.",
        ("1", "2.2")),
    # CHG-1232: the reviewed decline sentence only, so a decline has fixed wording and never improvises referrals
    # (r4a PD-12 named offices that may not exist). No pointers to other plans (user, 2026-12-23: option 2).
    "advice": Record("Advice and recommendations", DECLINE_REASONS["advice"]),
    **{key: Record(TERMS[key].label, TERMS[key].text, TERMS[key].sections)
       for key in ("scenarios", "periods", "baseline", "downscaling")},
}
