"""C-14a: IRT terms explained from the Technical Guidance Note (wave 2, CHG-1146).

Ask IRT explains a term only from reviewed text: each entry below restates what
``docs/technical_guidance_note.md`` says, in plain words, and cites its sections. A term the note
does not cover gets an honest "no reviewed explanation yet" (never improvised). The model only
picks which entry a question is about (``term``); the wording is fixed here.

Published metrics are explained from their reviewed calculation records (``evidence.py``) and the
note's metric sections, by hazard family; a metric the note does not define (sea-level rise) has
no reviewed explanation.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG

NO_REVIEWED_TEXT = ("IRT has no reviewed explanation of this yet, so I will not improvise one. The Technical "
                    "Guidance Note covers the scenarios, the analysis periods and the 1990-2010 baseline, how "
                    "climate models are combined, and how each published measure is calculated.")


@dataclass(frozen=True)
class Term:
    """One reviewed explanation: plain text restating the note, and the note sections it comes from."""

    label: str
    text: str
    sections: tuple[str, ...]


TERMS: dict[str, Term] = {
    "scenarios": Term(
        "Emissions scenarios (SSP2-4.5 and SSP5-8.5)",
        "IRT shows two possible futures from the latest global climate model experiments (CMIP6). SSP2-4.5, "
        "'middle of the road', is a future in which social, economic and technological trends carry on much as "
        "they have in the past; it is IRT's standard scenario. SSP5-8.5, 'fossil-fuelled development', is a future "
        "of rapid growth driven largely by fossil fuels, with much higher emissions. The numbers 4.5 and 8.5 are "
        "how strongly greenhouse gases warm the planet by 2100 in each future (in watts per square metre).",
        ("2.1",)),
    "periods": Term(
        "Analysis periods",
        "IRT summarises results over 21-year windows: 1990-2010 (the historical baseline), 2020-2040 (early "
        "century), 2040-2060 (mid-century, IRT's standard period) and 2060-2080 (late century). Each window "
        "includes both end years. A value describes average yearly conditions in the window; it is not a forecast "
        "for a particular year.",
        ("2.2", "4.3")),
    "baseline": Term(
        "The 1990-2010 baseline",
        "1990-2010 is IRT's historical baseline: the climate models' simulation of those years. It has two roles. "
        "It supplies the data used to set the local thresholds some measures count against (for example what "
        "counts as an unusually hot day for that place and time of year, or a very wet day), and it gives the "
        "historical values that future periods are compared with. The guidance note describes these roles; it "
        "does not give a reason for choosing that particular window.",
        ("2.2", "5.1")),
    "ensemble": Term(
        "Combining climate models (mean and median)",
        "IRT runs many climate models. For each place, scenario and period it combines their results into one "
        "summary. The median is the middle model value: half the models give a higher value and half a lower one. "
        "The mean gives every model an equal share. Models without a valid value are left out, not counted as "
        "zero, so the number of models can vary. Combining models reduces dependence on any one model, although "
        "models can share the same biases.",
        ("4.3",)),
    "downscaling": Term(
        "Downscaling",
        "Global climate models work on grids of about 100-300 km, too coarse for districts. IRT uses NASA's "
        "downscaled version of the models (NEX-GDDP-CMIP6), which corrects each model's values against a "
        "historical dataset based on observations and adds observed local detail on a grid of roughly 25-28 km. "
        "It cannot create new weather information below the models' own scale.",
        ("3.1", "3.2", "3.3")),
}
TERM_IDS = (*TERMS, "other")

#: Technical note sections that define the published measures of each card family (sections 5.x and
#: Appendix A); sea level is not covered by the note.
FAMILY_SECTIONS: dict[str, tuple[str, ...]] = {
    "daytime heat": ("5.1", "A.1"), "night-time heat": ("5.1", "A.1"), "heatwaves": ("5.1", "A.1"),
    "average temperature": ("5.1", "A.1"), "cold": ("5.1", "A.2"), "humid heat": ("5.4.1", "A.1"),
    "workplace heat stress": ("5.4", "A.1"), "extreme rainfall": ("5.2", "A.4"),
    "wet and dry spells": ("5.2", "A.4"), "drought": ("5.3", "A.3"), "river flooding": ("5.5", "A.5"),
}


def term_explanation(term: Optional[str]) -> tuple[str, dict[str, object]]:
    """Text and ``{status, sections}`` for an IRT term; unknown terms get the honest no-explanation reply."""
    entry = TERMS.get(term or "")
    if entry is None:
        return NO_REVIEWED_TEXT, {"status": "no_reviewed_explanation", "sections": []}
    return entry.text, {"status": "reviewed", "sections": list(entry.sections)}


def metric_sections(slug: str) -> tuple[str, ...]:
    """The note sections defining a published metric; () when the note does not cover it."""
    card = CARDS_BY_SLUG.get(slug)
    return FAMILY_SECTIONS.get(card.family, ()) if card else ()
