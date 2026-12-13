"""C-13 need-finding: guided questions, alternative readings, restatement and decline offers (wave 2).

Design: ``assistant/design_c13_need_finding.md`` (CHG-1131). The model reads meaning (how clear the
question is, the user's purpose); this module builds everything the user can tap from published
choices only, so every option and alternative maps to a plan the planner's own checks accept
(``Assistant.plan_is_runnable``). Nothing here reads the user's wording.

``maps_to`` is the shared shape of a runnable plan: ``{task, metrics, places, state, level, period,
scenario}``; ``places`` holds ``{state, district, block}`` dicts so a place resolves without
ambiguity. Labels carry no numbers other than period labels and the thresholds in published names
(no invented cutoffs, ruling 2).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Optional

from india_resilience_tool.assistant.catalogue import DEFAULTS, SCENARIO_LABELS
from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG
from india_resilience_tool.assistant.plain_labels import PLAIN_LABELS

#: Slot names shared with the wave 2 labels (``settled``, ``question_slot``, option and reading slots).
SLOTS = ("place", "hazard", "hazard_detail", "horizon", "scenario", "level", "task")
#: The order guided questions follow; the place is the one thing Ask IRT must ask (decision Q1).
QUESTION_ORDER = ("place", "hazard", "hazard_detail", "horizon")
#: Clarifying turns allowed before Ask IRT answers with its standard choices.
MAX_QUESTIONS = 3
SHOW_ME_LABEL = "Just show me something (standard choices)"
PLACE_ENTRY_LABEL = "Type the district or block"


@dataclass(frozen=True)
class HazardGroup:
    """A hazard as users name it, over one or more card families, with its headline and narrower measures."""

    key: str
    label: str
    families: tuple[str, ...]
    headline: str
    #: Narrower measures offered for ``hazard_detail``: (option label, metric slug).
    details: tuple[tuple[str, str], ...]


HAZARD_GROUPS: tuple[HazardGroup, ...] = (
    HazardGroup("heat", "Heat", ("daytime heat", "night-time heat", "humid heat", "workplace heat stress",
                                 "heatwaves", "average temperature"),
                "txge35_extreme_heat_days",
                (("Very hot days (35 °C and above)", "txge35_extreme_heat_days"),
                 ("Hot nights (above 25 °C)", "tasmin_tropical_nights_gt25"),
                 ("Humid heat", "twb_annual_max"),
                 ("Heat stress for outdoor work (30 °C and above)", "wbgt_outdoor_route_b_days_ge_30"))),
    HazardGroup("rain", "Heavy rain and flooding", ("extreme rainfall", "river flooding", "wet and dry spells"),
                "pr_max_5day_precip",
                (("Wettest five days of the year", "pr_max_5day_precip"),
                 ("Very heavy rain days", "r20mm_very_heavy_precip_days"),
                 ("Wettest day of the year", "pr_max_1day_precip"))),
    HazardGroup("drought", "Drought", ("drought",), "pr_consecutive_dry_days_lt1mm",
                (("Months in rainfall drought", "spi3_count_months_lt_minus1"),
                 ("Longest dry spell", "pr_consecutive_dry_days_lt1mm"),
                 ("Drought episodes", "spi3_count_events_lt_minus1"))),
    HazardGroup("cold", "Cold", ("cold",), "tnle10_cold_nights",
                (("Cold nights (10 °C or below)", "tnle10_cold_nights"),
                 ("Cold days (15 °C or below)", "txle15_cold_days"))),
    HazardGroup("sea", "Sea-level rise", ("sea level",), "relative_sea_level_change_mm", ()),
)
GROUPS_BY_KEY = {group.key: group for group in HAZARD_GROUPS}
#: Hazard options when the hazard is open (sea level is added for coastal places in place of cold).
HAZARD_OPTION_KEYS = ("heat", "rain", "drought", "cold")
#: Headline measures compared when several places are shown with no hazard settled (compare_places takes 1-4).
SEVERAL_PLACE_HEADLINES = ("txge35_extreme_heat_days", "tasmin_tropical_nights_gt25", "pr_max_5day_precip",
                           "pr_consecutive_dry_days_lt1mm")
HORIZONS: tuple[tuple[str, str], ...] = (("The next 20 years (2020-2040)", "2020-2040"),
                                         ("Mid-century (2040-2060)", "2040-2060"),
                                         ("Late century (2060-2080)", "2060-2080"))
#: The published period nearest each horizon wording, for alternative readings.
LATER_PERIOD = {"2020-2040": "2040-2060", "2040-2060": "2060-2080", "2060-2080": "2040-2060"}


def group_of(families: Iterable[str]) -> Optional[HazardGroup]:
    """The one hazard group covering every family given, or None (no family, or families of several groups)."""
    families = [f for f in families if f]
    groups = {group.key for group in HAZARD_GROUPS for f in families if f in group.families}
    return GROUPS_BY_KEY[groups.pop()] if len(groups) == 1 else None


def group_of_metric(slug: Optional[str]) -> Optional[HazardGroup]:
    """The hazard group of a metric: by its headline or narrower measures, else by its card's family."""
    for group in HAZARD_GROUPS:
        if slug == group.headline or slug in {s for _, s in group.details}:
            return group
    card = CARDS_BY_SLUG.get(slug or "")
    return group_of([card.family]) if card else None


def lower_first(text: str) -> str:
    """Lower-case only the first letter, so units such as °C keep their case mid-sentence."""
    return text[:1].lower() + text[1:] if text and not text[:2].isupper() else text


def place_dict(place: Any) -> dict[str, Optional[str]]:
    """A ``Place`` as the ``{state, district, block}`` dict used in ``maps_to``."""
    return {"state": place.state, "district": place.district, "block": getattr(place, "block", None)}


def measure_name(slug: str) -> str:
    """The plain user-facing name of a metric (CHG-1116), lower-cased mid-sentence by the caller if needed."""
    entry = PLAIN_LABELS.get(slug)
    return entry.name if entry else slug


def standard_spec(places: list[Any], state: Optional[str], group: Optional[HazardGroup],
                  period: Optional[str] = None, metric: Optional[str] = None) -> Optional[dict[str, Any]]:
    """The standard plan for what is settled: one place, several places, or a state (decision Q1).

    One place: a profile, or the change of the hazard's headline (or chosen) measure. Several places:
    the places side by side. A state with no place: a district ranking on the headline measure. None
    when no place is known.
    """
    level = "block" if places and all(getattr(p, "block", None) for p in places) else "district"
    spec: dict[str, Any] = {"places": [place_dict(p) for p in places], "state": state, "level": level,
                            "period": period or DEFAULTS["period"], "scenario": DEFAULTS["scenario"]}
    slug = metric or (group.headline if group else None)
    if len(places) == 1:
        return {**spec, "task": "compare_periods" if slug else "profile", "metrics": [slug] if slug else []}
    if len(places) > 1:
        metrics = [slug] if slug else list(SEVERAL_PLACE_HEADLINES)
        return {**spec, "task": "compare_places", "metrics": metrics}
    if state:
        return {**spec, "task": "rank", "level": "district", "metrics": [slug or HAZARD_GROUPS[0].headline]}
    return None


def show_me_option(places: list[Any], state: Optional[str], group: Optional[HazardGroup],
                   period: Optional[str] = None, metric: Optional[str] = None) -> Optional[dict[str, Any]]:
    """The 'just show me' option once a place is known; None before (decision Q1)."""
    spec = standard_spec(places, state, group, period, metric)
    if spec is None:
        return None
    return {"label": SHOW_ME_LABEL, "slot": "show_me", "maps_to": spec, "free_text": False}


def next_slot(places: list[Any], state: Optional[str], group: Optional[HazardGroup], horizon_set: bool,
              asked: Iterable[str]) -> Optional[str]:
    """The next slot to ask about, in ``QUESTION_ORDER``; a slot asked once counts as settled."""
    asked = set(asked)
    settled = {"place": bool(places or state), "hazard": group is not None,
               "hazard_detail": group is None or len(group.details) < 2, "horizon": horizon_set}
    for slot in QUESTION_ORDER:
        if not settled[slot] and slot not in asked:
            if slot == "hazard_detail" and group is None:
                continue
            return slot
    return None


def build_options(slot: str, places: list[Any], state: Optional[str], group: Optional[HazardGroup],
                  coastal: bool = False, period: Optional[str] = None) -> list[dict[str, Any]]:
    """Options for a guided question about ``slot``, each mapped to a runnable plan (code-built, design §3)."""
    if slot == "place":
        return [{"label": PLACE_ENTRY_LABEL, "slot": "place", "maps_to": {}, "free_text": True}]
    options: list[dict[str, Any]] = []
    if slot == "hazard":
        keys = [k for k in HAZARD_OPTION_KEYS if not (coastal and k == "cold")] + (["sea"] if coastal else [])
        for key in keys:
            hazard = GROUPS_BY_KEY[key]
            spec = standard_spec(places, state, hazard, period)
            if spec:
                options.append({"label": hazard.label, "slot": "hazard", "maps_to": spec, "free_text": False})
    elif slot == "hazard_detail" and group is not None:
        for label, slug in group.details:
            spec = standard_spec(places, state, group, period, metric=slug)
            if spec:
                options.append({"label": label, "slot": "hazard_detail", "maps_to": spec, "free_text": False})
    elif slot == "horizon":
        for label, value in HORIZONS:
            spec = standard_spec(places, state, group, value)
            if spec:
                options.append({"label": label, "slot": "horizon", "maps_to": spec, "free_text": False})
    return options


QUESTIONS = {
    "place": "Which district or block should I look at?",
    "hazard": "Which kind of climate hazard matters most to you?",
    "hazard_detail": "Which part of {hazard} matters most?",
    "horizon": "How far ahead are you planning?",
}


def question_text(slot: str, group: Optional[HazardGroup]) -> str:
    """The guided question for ``slot`` (fixed wording, no invented examples)."""
    return QUESTIONS[slot].format(hazard=(group.label.lower() if group else "it"))


def spec_from_plan(plan: Any) -> dict[str, Any]:
    """The ``maps_to`` shape of a checked plan."""
    return {"task": plan.task, "metrics": [m.slug for m in plan.metrics], "places": [place_dict(p) for p in plan.places],
            "state": plan.state, "level": plan.level, "period": plan.period, "scenario": plan.scenario}


def alternative_readings(plan: Any, coastal: bool = False) -> list[dict[str, Any]]:
    """Two or three other readings of a partly clear question, built from what the user did not state.

    A hazard the user left open becomes other hazards; an unstated period a later one; an unstated
    scenario the high-emissions one. Each keeps the answered plan and changes only the listed slots.
    """
    base = spec_from_plan(plan)
    origins = getattr(plan, "origins", {}) or {}
    readings: list[dict[str, Any]] = []
    current = group_of_metric(base["metrics"][0]) if base["metrics"] else None
    hazard_open = plan.task == "profile" or current is None or not getattr(plan, "families", None)
    places = plan.places
    if plan.task == "profile" or hazard_open:
        for key in [k for k in ("heat", "rain", "drought") if not current or k != current.key][:2]:
            group = GROUPS_BY_KEY[key]
            spec = standard_spec(places, plan.state, group, plan.period) if places or plan.state else None
            if plan.task == "rank" and spec:
                spec = {**base, "metrics": [group.headline]}
            if spec:
                readings.append({"label": f"{group.label} instead", "changes": ["hazard"], "maps_to": spec})
    elif current is not None and len(current.details) > 1:
        chosen = base["metrics"][0]
        for label, slug in current.details:
            if slug != chosen:
                readings.append({"label": label, "changes": ["hazard_detail"],
                                 "maps_to": {**base, "metrics": [slug]}})
                break
    period_origin = getattr(origins.get("period"), "origin", "default")
    if period_origin == "default":
        later = LATER_PERIOD.get(plan.period, "2060-2080")
        readings.append({"label": f"Later in the century ({later})", "changes": ["horizon"],
                         "maps_to": {**base, "period": later}})
    scenario_origin = getattr(origins.get("scenario"), "origin", "default")
    if scenario_origin == "default" and plan.scenario != "ssp585":
        readings.append({"label": "If emissions keep rising (high emissions)", "changes": ["scenario"],
                         "maps_to": {**base, "scenario": "ssp585"}})
    return readings[:3]


def held_part_reading(plan: Any) -> Optional[dict[str, Any]]:
    """The part of a snapshot-plus-projection request that was not answered, as a one-tap reading.

    ``plan.held_metrics`` holds it (user decision 2026-12-13). The period and scenario are left to the
    defaults, since the answered part may be a snapshot that has neither.
    """
    held = list(getattr(plan, "held_metrics", None) or [])
    if not held:
        return None
    names = " and ".join(lower_first(measure_name(s)) for s in held)
    spec = {**spec_from_plan(plan), "metrics": held, "period": None, "scenario": None}
    return {"label": f"Also show {names}", "changes": ["hazard_detail"], "maps_to": spec}


def restatement(plan: Any, need: Optional[str]) -> dict[str, Any]:
    """'Here is what I understood', written from the plan (design §3); ``need`` is the model's purpose phrase."""
    places = [place_dict(p) for p in plan.places]
    names = [p.block or p.district for p in plan.places] or ([plan.state] if plan.state else [])
    where = " and ".join(names) if len(names) <= 2 else ", ".join(names[:-1]) + " and " + names[-1]
    metrics = [m.slug for m in plan.metrics]
    what = ", ".join(lower_first(measure_name(s)) for s in metrics) if metrics else "the main climate hazards"
    scenario = SCENARIO_LABELS.get(plan.scenario, plan.scenario)
    purpose = (need or "").strip().rstrip(".")
    aim = f" Your aim: {purpose[:1].lower() + purpose[1:]}." if purpose else ""
    text = (f"Here is what I understood.{aim} I am showing {what} for {where}, for {plan.period} under {scenario}. "
            "Tell me if I got it wrong.")
    period_origin = getattr((plan.origins or {}).get("period"), "origin", "default")
    scenario_origin = getattr((plan.origins or {}).get("scenario"), "origin", "default")
    return {"text": text, "places": places, "metrics": metrics,
            "period": plan.period if period_origin != "default" else "standard",
            "scenario": plan.scenario if scenario_origin != "default" else None, "purpose": purpose or None}


def decline_offers(plan: Any, previous: Any = None) -> list[dict[str, Any]]:
    """What IRT can show instead of a declined question: one-tap readings built from published data.

    Uses the declined plan's places and hazard, else the previous answer's; with only a state, district
    rankings; with nothing known, none (the decline text lists what IRT can do).
    """
    places = list(getattr(plan, "places", None) or []) or list(getattr(previous, "places", None) or [])
    state = getattr(plan, "state", None) or getattr(previous, "state", None)
    group = group_of(getattr(plan, "families", None) or [])
    if group is None and previous is not None and getattr(previous, "metrics", None):
        group = group_of_metric(previous.metrics[0].slug)
    offers: list[dict[str, Any]] = []
    if places or state:
        if group is not None:
            spec = standard_spec(places, state, group)
            if spec:
                offers.append({"label": f"Show how {group.label.lower()} is projected to change", "changes": ["task"],
                               "maps_to": spec})
        spec = standard_spec(places, state, None)
        if spec and (group is None or spec["task"] != "compare_periods"):
            label = ("Show this place's main climate hazards" if spec["task"] == "profile"
                     else "Compare the places hazard by hazard" if spec["task"] == "compare_places"
                     else f"Rank the districts of {state} on very hot days")
            offers.append({"label": label, "changes": ["task"], "maps_to": spec})
        if state and not places and group is None:
            for key in ("drought", "rain"):
                hazard = GROUPS_BY_KEY[key]
                offers.append({"label": f"Rank the districts of {state} on {lower_first(measure_name(hazard.headline))}",
                               "changes": ["task"], "maps_to": {**standard_spec([], state, hazard)}})
    else:
        # No place: an all-India ranking on the headline measure of each hazard the question involves.
        families = list(getattr(plan, "families", None) or [])
        groups = [g for g in HAZARD_GROUPS if any(f in g.families for f in families)] or ([group] if group else [])
        for hazard in groups[:2]:
            offers.append({"label": f"Rank the districts of India on {lower_first(measure_name(hazard.headline))}",
                           "changes": ["task"],
                           "maps_to": {"task": "rank", "metrics": [hazard.headline], "places": [], "state": None,
                                       "level": "district", "period": DEFAULTS["period"],
                                       "scenario": DEFAULTS["scenario"]}})
    return offers[:3]
