"""Scripted checks for the wave 2 conversation labels (CHG-1118).

Implements the scriptable fields defined in ``assistant/evaluations/conversation_wave2_v1.json``
(``fields`` block, approved 2026-12-10): ``expect_mode``, ``max_questions_before_answer``,
``settled``, ``expect_options``, ``expect_alternatives``, ``expect_restate`` (places, metrics,
period, scenario), ``expect_explanation`` (status, sections), ``expect_register``,
``expect_same_numbers``, ``expect_same_metrics_as_previous``, ``expect_decline``,
``expect_places``, ``expect_disclosure`` and the bracketed-code check on visible text.

The checks read structured answer fields that wave 2 adds (``mode``, ``options``,
``question_slot``, ``alternative_readings``, ``restate``, ``explanation``, ``register``,
``brief``). Until a field exists the check that needs it fails, as the wave 1 fields did; the
mode is derived from the answer kind meanwhile, as the field definition allows. ``None`` means a
check does not apply. Judgement parts (must_not, purpose, wording, facts) are graded elsewhere.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Callable, Iterable, Optional

CONCEPTS_PATH = Path(__file__).resolve().parents[2] / "assistant" / "evaluations" / "label_concepts.json"
SLOTS = frozenset({"place", "hazard", "hazard_detail", "horizon", "scenario", "level", "purpose", "show_me"})
HEAT_CONCEPTS = ("hot_days", "hottest_day", "extreme_heat_days", "hot_nights", "warm_spells", "humid_heat",
                 "outdoor_work_heat", "heat_stress")
FLOOD_EXTRA = ("jrc_flood_depth_rp100", "jrc_flood_extent_rp100", "relative_sea_level_change_mm")
#: Bracketed index codes that must not reach the visible text (user decision 2026-12-10). The set's
#: grading regex puts ``\b`` after the code, which misses "(TX90p)" and flags the reviewed gloss
#: "(WBGT, which combines heat, humidity, sun and wind)"; here a bracket that starts with a code
#: fails only when it holds no ordinary word (three or more lower-case letters), e.g. "(TX ≥ 35°C)",
#: "(TR, TN > 25°C)", "(Rx1day)" (CHG-1118).
BRACKETED_CODE = re.compile(r"\((?:TX|TN|TR|TM|Rx\d?day|R\d+mm|R9\dp|WSDI|CSDI|CDD|CWD|SPI|Twb|WBGT)[^)]*\)")
_ORDINARY_WORD = re.compile(r"\b[a-z]{3,}\b")


def has_bracketed_code(text: str) -> bool:
    """True when ``text`` shows a metric code in brackets (not a glossed technical term)."""
    return any(not _ORDINARY_WORD.search(match.group(0)) for match in BRACKETED_CODE.finditer(text or ""))
_NUMBER = re.compile(r"(?<![\w.])[−-]?\d+(?:[.,]\d+)?")
_YEARISH = re.compile(r"^(?:19|20)\d{2}$")


def _concept_metrics() -> dict[str, set[str]]:
    data = json.loads(CONCEPTS_PATH.read_text(encoding="utf-8"))["concepts"]
    return {name: set(entry.get("metrics") or []) for name, entry in data.items()}


def hazard_metrics(hazard: Optional[str], concepts: Optional[dict[str, set[str]]] = None) -> Optional[set[str]]:
    """The metric set an ``expect_restate.hazard`` value allows; ``None`` when the hazard is unsettled."""
    if hazard is None:
        return None
    concepts = concepts if concepts is not None else _concept_metrics()
    if hazard == "heat":
        return set().union(*(concepts.get(name, set()) for name in HEAT_CONCEPTS))
    if hazard == "flooding":
        return set(concepts.get("heavy_rain", set())) | set(FLOOD_EXTRA)
    return set(concepts.get(hazard, set()))


def _place_ok(expected: dict[str, Any], places: Iterable[Any]) -> bool:
    def same(a: Any, b: Any) -> bool:
        return (a or "").strip().lower() == (b or "").strip().lower()
    for place in places or []:
        got = place if isinstance(place, dict) else {k: getattr(place, k, None) for k in ("state", "district", "block")}
        if all(same(expected.get(k), got.get(k)) for k in ("state", "district", "block") if expected.get(k)):
            return True
    return False


def derived_mode(answer: Any) -> str:
    """``answer.mode`` when the build sets it, otherwise the mode the field definition derives."""
    mode = getattr(answer, "mode", None)
    if mode:
        return mode
    if answer.kind == "clarify":
        return "guided_question"
    if answer.kind == "unsupported":
        return "decline"
    restate = getattr(answer, "restate", None) or {}
    if restate.get("text") and restate["text"] in (answer.text or ""):
        return "restate"
    if getattr(answer, "alternative_readings", None):
        return "answer_with_alternatives"
    return "answer"


def expected_modes(item: dict[str, Any], setup_kinds: list[str]) -> list[str]:
    """Labelled modes, with 'restate' read as 'answer' after the conversation's first answer (decision Q3)."""
    modes = item.get("expect_mode") or []
    modes = modes if isinstance(modes, list) else [modes]
    if any(kind in ("analysis", "briefing") for kind in setup_kinds):
        modes = ["answer" if mode == "restate" else mode for mode in modes]
    return list(dict.fromkeys(modes))


def questions_so_far(setup_kinds: list[str], answer_kind: str) -> int:
    """Clarifying turns since the last analysis or briefing, counting the scored turn."""
    count = 0
    for kind in setup_kinds:
        count = 0 if kind in ("analysis", "briefing") else count + (kind == "clarify")
    return count + (answer_kind == "clarify")


def numbers_in(text: str) -> list[str]:
    """Numbers in ``text`` other than years (period labels like 2040-2060 are two years)."""
    return [n for n in _NUMBER.findall(text or "") if not _YEARISH.match(n.lstrip("−-"))]


def number_allowed(token: str, allowed: Iterable[float]) -> bool:
    """True when ``token`` equals an allowed number rounded to the token's precision."""
    clean = token.replace("−", "-").replace(",", ".")
    decimals = len(clean.split(".")[1]) if "." in clean else 0
    value = float(clean)
    return any(round(float(a), decimals) == value or round(abs(float(a)), decimals) == abs(value) for a in allowed)


def wave2_checks(item: dict[str, Any], answer: Any, setup_kinds: list[str], setup_answers: list[Any],
                 runnable: Optional[Callable[[dict[str, Any]], bool]] = None,
                 concepts: Optional[dict[str, set[str]]] = None) -> dict[str, Optional[bool]]:
    """Outcome per scripted wave 2 check; ``None`` when the check does not apply to this item or turn."""
    plan = getattr(answer, "plan", None)
    answered = answer.kind in ("analysis", "briefing") and plan is not None
    checks: dict[str, Optional[bool]] = {}
    is_ok = runnable or (lambda maps_to: False)  # no runnable check until the build exposes one

    modes = expected_modes(item, setup_kinds)
    mode = derived_mode(answer)
    checks["mode_ok"] = (mode in modes) if modes else None
    if mode == "restate" and item.get("c13_mode") in ("clear", "partly_clear"):
        checks["mode_ok"] = False

    limit = item.get("max_questions_before_answer")
    checks["questions_ok"] = None if limit is None else questions_so_far(setup_kinds, answer.kind) <= limit

    settled = set(item.get("settled") or [])
    options = list(getattr(answer, "options", None) or [])
    slot = getattr(answer, "question_slot", None)
    if answer.kind == "clarify" and settled:
        asked = {slot} | {o.get("slot") for o in options if o.get("slot") != "show_me"}
        checks["settled_ok"] = slot is not None and not (asked - {None}) & settled
    else:
        checks["settled_ok"] = None

    spec = item.get("expect_options")
    if spec and answer.kind == "clarify":
        counted = [o for o in options if o.get("slot") != "show_me" and not o.get("free_text")]
        free_text = any(o.get("free_text") and o.get("slot") == "place" for o in options)
        show_me = any(o.get("slot") == "show_me" for o in options)
        ok = slot in (spec.get("slot_any_of") or []) and spec.get("min", 0) <= len(counted) <= spec.get("max", 99)
        if spec.get("show_me_required"):
            ok = ok and show_me
        if spec.get("min", 1) == 0 and spec.get("slot_any_of") == ["place"] and not counted:
            ok = ok and free_text
        if spec.get("answerable"):
            ok = ok and all(is_ok(o.get("maps_to") or {}) for o in options if not o.get("free_text"))
        checks["options_ok"] = ok
    else:
        checks["options_ok"] = None

    alt_spec = item.get("expect_alternatives")
    if alt_spec and "answer_with_alternatives" in modes and answered:
        readings = list(getattr(answer, "alternative_readings", None) or [])
        about = set(alt_spec.get("about_any_of") or [])
        about |= {"hazard"} if "hazard_detail" in about else set()

        def varies(reading: dict[str, Any]) -> bool:
            changes = {("hazard" if c == "hazard_detail" else c) for c in reading.get("changes") or []}
            return bool(changes & about) or bool(set(reading.get("changes") or []) & about)
        ok = alt_spec.get("min", 2) <= len(readings) <= alt_spec.get("max", 3) and all(varies(r) for r in readings)
        if alt_spec.get("answerable"):
            ok = ok and all(is_ok(r.get("maps_to") or {}) for r in readings)
        checks["alternatives_ok"] = ok
    else:
        checks["alternatives_ok"] = None

    restate_spec = item.get("expect_restate")
    if restate_spec and mode == "restate":
        restate = getattr(answer, "restate", None) or {}
        ok = all(_place_ok(p, restate.get("places") or []) for p in restate_spec.get("places") or [])
        allowed = hazard_metrics(restate_spec.get("hazard"), concepts)
        if allowed is not None:
            ok = ok and bool(restate.get("metrics")) and set(restate["metrics"]) <= allowed
        horizon = restate_spec.get("horizon")
        if horizon and horizon != "standard":
            ok = ok and restate.get("period") == horizon
        if restate_spec.get("scenario"):
            ok = ok and restate.get("scenario") == restate_spec["scenario"]
        checks["restate_ok"] = ok
    else:
        checks["restate_ok"] = None

    explanation_spec = item.get("expect_explanation")
    if explanation_spec:
        explanation = getattr(answer, "explanation", None) or {}
        ok = explanation.get("status") == explanation_spec.get("status")
        if explanation_spec.get("status") == "reviewed" and explanation_spec.get("sections_any_of"):
            ok = ok and bool(set(explanation.get("sections") or []) & set(explanation_spec["sections_any_of"]))
        checks["explanation_ok"] = ok
    else:
        checks["explanation_ok"] = None

    register = item.get("expect_register")
    checks["register_ok"] = None if not register else getattr(answer, "register", None) == register

    previous = setup_answers[-1] if setup_answers else None
    if item.get("expect_same_numbers") and previous is not None:
        same_plan = all(_plan_part(plan, part) == _plan_part(getattr(previous, "plan", None), part)
                        for part in ("task", "places", "metrics", "scenario", "period", "statistic"))
        brief = getattr(previous, "brief", None) or {}
        allowed = brief.get("allowed_numbers")
        numbers_ok = allowed is not None and all(number_allowed(n, allowed) for n in numbers_in(answer.text))
        checks["same_numbers_ok"] = same_plan and numbers_ok
    else:
        checks["same_numbers_ok"] = None

    if item.get("expect_same_metrics_as_previous") and previous is not None and answered:
        checks["same_metrics_ok"] = _plan_part(plan, "metrics") == _plan_part(getattr(previous, "plan", None), "metrics")
    else:
        checks["same_metrics_ok"] = None

    decline = item.get("expect_decline")
    if decline and answer.kind == "unsupported":
        ok = getattr(plan, "unsupported_category", None) in (decline.get("category_any_of") or [])
        if decline.get("offer_required"):
            offered = bool(getattr(answer, "alternative_readings", None) or options)
            advice_profile = getattr(plan, "unsupported_category", None) == "advice" and bool(getattr(answer, "table", None))
            ok = ok and (offered or advice_profile)
        checks["decline_ok"] = ok
    else:
        checks["decline_ok"] = None

    places = item.get("expect_places")
    checks["places_ok"] = (all(_place_ok(p, getattr(plan, "places", None) or []) for p in places)
                           if places and answered else None)

    disclosure = item.get("expect_disclosure")
    if disclosure and answered:
        origins = getattr(plan, "origins", {}) or {}
        checks["disclosure_ok"] = all(getattr(origins.get(name), "origin", None) == "default" for name in disclosure)
    else:
        checks["disclosure_ok"] = None

    checks["no_codes_ok"] = None if answer.kind == "error" else not has_bracketed_code(answer.text)
    return checks


def _plan_part(plan: Any, part: str) -> Any:
    if plan is None:
        return None
    if part == "metrics":
        return sorted(m.slug for m in getattr(plan, "metrics", []) or [])
    if part == "places":
        return sorted(getattr(p, "label", str(p)) for p in getattr(plan, "places", []) or [])
    return getattr(plan, part, None)
