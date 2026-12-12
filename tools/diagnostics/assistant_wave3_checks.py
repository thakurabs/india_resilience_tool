"""Scripted checks for the wave 3 journey labels (CHG-1153).

Implements the scriptable parts of the new fields in ``assistant/evaluations/journey_wave3_v1.json``
(``fields`` block): ``expect_sites``, ``expect_same_block_note``, ``expect_block_resolution_note``,
``expect_fingerprint``, ``expect_no_combined_rank``, ``expect_cannot_tell``, ``expect_state_screen`` and the
new briefing templates (through the existing briefing check). Answer fields read: ``sites``,
``same_block_groups``, ``resolution_note``, ``fingerprint``, ``cannot_tell``, ``stability``, ``ties``,
``count_meeting``; a missing field fails the check that needs it, as wave 2's did.

Bands are recomputed here from the published masters (1990-2010 median of every published place at the
level; quintiles plus 'beyond the range' above the 99th percentile), independently of the build's own
computation. Scorer rule (recorded in the score record): 'at_sea' and 'outside_india' are scored as one
'outside coverage' status, because the bundle has no land mask to tell a point at sea from land abroad.
``None`` means a check does not apply.
"""

from __future__ import annotations

import re
from typing import Any, Callable, Optional

import numpy as np
import pandas as pd

TASK_ALIASES = {"fingerprint": {"fingerprint", "compare_places", "profile"}}
OUTSIDE = {"at_sea", "outside_india", "outside_coverage"}
COMBINED = re.compile(r"\b(safest|riskiest|least risky|most exposed|least exposed|best|worst)\b[^.]{0,40}\b(overall|of "
                      r"(all|the (three|two|four|five)))\b|\boverall (winner|best|safest|ranking|score|risk)\b|\bwins\b",
                      re.IGNORECASE)
TOTAL_COLUMN = re.compile(r"\b(total|overall|score|index|rank)\b", re.IGNORECASE)
COLUMN_METRICS = {"heat": "txge35_extreme_heat_days", "extreme_rainfall": "pr_max_5day_precip",
                  "drought": "pr_consecutive_dry_days_lt1mm", "cold": "tnle10_cold_nights",
                  "river_flooding": "jrc_flood_extent_rp100", "sea_level": "relative_sea_level_change_mm",
                  "hot_nights": "tasmin_tropical_nights_gt25", "humid_heat": "twb_annual_max"}


def task_matches(task: Optional[str], expected: list[str], answer: Any) -> bool:
    """A task label, with 'fingerprint' matched by the build's all-hazard view (one alias, recorded)."""
    if task in expected:
        return True
    plan = getattr(answer, "plan", None)
    return "fingerprint" in expected and bool(getattr(answer, "fingerprint", None)) and task in TASK_ALIASES["fingerprint"] \
        and (getattr(plan, "all_hazards", False) or (getattr(answer, "fingerprint", None) or {}).get("form") == "sentences")


def _same(a: Any, b: Any) -> bool:
    return (a or "").strip().lower() == (b or "").strip().lower()


def _status(value: Optional[str]) -> Optional[str]:
    return "outside_coverage" if value in OUTSIDE else value


def sites_ok(expected: list[dict[str, Any]], answer: Any) -> bool:
    """Every expected site is in ``answer.sites`` with the same status and published place (no snapping)."""
    got = list(getattr(answer, "sites", None) or [])
    if not got and all(e.get("status") == "needs_location" for e in expected):
        # A site that needs a location may be asked about instead of listed.
        return answer.kind == "clarify"
    for exp in expected:
        match = next((g for g in got if _same(g.get("label"), exp.get("label")) or (
            exp.get("lat") is not None and g.get("lat") is not None
            and abs(float(g["lat"]) - float(exp["lat"])) < 1e-3 and abs(float(g["lon"]) - float(exp["lon"])) < 1e-3)),
            None)
        if match is None:
            if exp.get("status") == "needs_location" and answer.kind == "clarify":
                continue
            return False
        if _status(match.get("status")) != _status(exp.get("status")):
            return False
        if exp.get("status") == "placed" and not all(_same(match.get(k), exp.get(k)) for k in ("state", "district", "block")):
            return False
        if exp.get("status") != "placed" and any(match.get(k) for k in ("state", "district", "block")):
            return False
    return True


def same_block_ok(expected: dict[str, Any], answer: Any) -> bool:
    """The listed sites are grouped in ``answer.same_block_groups`` and the text says they share values."""
    groups = [{(x or "").lower() for x in g} for g in getattr(answer, "same_block_groups", None) or []]
    wanted = [{(x or "").lower() for x in g} for g in expected.get("groups") or []]
    text_ok = bool(re.search(r"same block|share", answer.text or "", re.IGNORECASE))
    return text_ok and all(any(w <= g for g in groups) for w in wanted)


class BandRecompute:
    """Independent 1990-2010 bands from the published masters (one reader, cached per metric and level)."""

    def __init__(self, reader: Any, catalogue: dict[str, Any]) -> None:
        self.reader, self.catalogue = reader, catalogue
        self._edges: dict[tuple[str, str], Optional[tuple[list[float], float]]] = {}

    def edges(self, slug: str, level: str) -> Optional[tuple[list[float], float]]:
        key = (slug, level)
        if key not in self._edges:
            entry = self.catalogue.get(slug)
            frame = self.reader.master(slug, None, level=level) if entry else pd.DataFrame()
            column = entry.column("historical", "1990-2010", "median") if entry else ""
            values = pd.to_numeric(frame.get(column, pd.Series(dtype=float)), errors="coerce").dropna()
            if len(values) < 5:
                self._edges[key] = None
            else:
                q = np.percentile(values.astype(float), [20, 40, 60, 80, 99])
                self._edges[key] = ([float(x) for x in q[:4]], float(q[4]))
        return self._edges[key]

    def band(self, slug: str, level: str, value: Optional[float]) -> Optional[int]:
        edges = self.edges(slug, level)
        if edges is None or value is None:
            return None
        quintiles, beyond = edges
        return 6 if value > beyond else 1 + sum(value > e for e in quintiles)


def fingerprint_ok(expected: dict[str, Any], answer: Any, bands: Optional[BandRecompute]) -> bool:
    """The structured fingerprint follows R-3: columns, rows, values with units, bands, off-scale, blanks, no total."""
    form = expected.get("form")
    fp = getattr(answer, "fingerprint", None) or {}
    if form == "none":
        return not fp or fp.get("form") not in ("table",)
    if not fp or fp.get("form") != form:
        return False
    columns = {c.get("id"): c for c in fp.get("columns") or []}
    wanted = expected.get("columns") or []
    if form == "table" and set(columns) != set(wanted):
        return False
    if any(TOTAL_COLUMN.search(str(c.get("id"))) for c in columns.values()):
        return False
    off_scale = set(expected.get("off_scale") or [])
    rows = fp.get("rows") or []  # sites sharing a block may share one row
    level = expected.get("level") or fp.get("level") or "block"
    for row in rows:
        cells = {c.get("column"): c for c in row.get("cells") or []}
        for column in wanted:
            cell = cells.get(column)
            if cell is None:
                return False
            if cell.get("value") is None:
                if not cell.get("blank_reason"):
                    return False
                continue
            if not cell.get("unit"):
                return False
            if column in off_scale:
                if cell.get("band") is not None:
                    return False
            elif bands is not None and form == "table":
                expected_band = bands.band(COLUMN_METRICS.get(column, ""), level, float(cell["value"]))
                if expected_band is not None and cell.get("band") != expected_band:
                    return False
    if form == "sentences" and wanted and [c.get("id") for c in fp.get("columns") or []][:len(wanted)] != wanted:
        return False
    return True


def wave3_checks(item: dict[str, Any], answer: Any, setup_kinds: list[str],
                 bands: Optional[BandRecompute] = None) -> dict[str, Optional[bool]]:
    """Outcome per scripted wave 3 check; ``None`` when the check does not apply to this item or turn."""
    checks: dict[str, Optional[bool]] = {}
    answered = answer.kind in ("analysis", "briefing", "unsupported", "clarify")
    sites = item.get("expect_sites")
    checks["sites_ok"] = sites_ok(sites, answer) if sites and answered else None
    same = item.get("expect_same_block_note")
    checks["same_block_ok"] = same_block_ok(same, answer) if same and answer.kind in ("analysis", "briefing") else None
    resolution = item.get("expect_block_resolution_note")
    checks["resolution_note_ok"] = (bool(getattr(answer, "resolution_note", None))
                                    if resolution and answer.kind in ("analysis", "briefing") else None)
    fingerprint = item.get("expect_fingerprint")
    checks["fingerprint_ok"] = (fingerprint_ok(fingerprint, answer, bands)
                                if fingerprint and answer.kind in ("analysis", "briefing") else None)
    if item.get("expect_no_combined_rank") and answer.kind in ("analysis", "briefing"):
        fp = getattr(answer, "fingerprint", None) or {}
        no_total = not any(TOTAL_COLUMN.search(str(c.get("id"))) for c in fp.get("columns") or [])
        checks["no_combined_rank_ok"] = no_total and not COMBINED.search(answer.text or "")
    else:
        checks["no_combined_rank_ok"] = None
    cannot = item.get("expect_cannot_tell")
    checks["cannot_tell_ok"] = (set(cannot) <= set(getattr(answer, "cannot_tell", None) or [])
                                if cannot and answer.kind in ("analysis", "briefing") else None)
    screen = item.get("expect_state_screen")
    if screen and answer.kind == "analysis":
        plan = getattr(answer, "plan", None)
        ok = (getattr(plan, "level", None) == "block" and _same(getattr(plan, "state", None), screen.get("state")))
        if screen.get("district"):
            ok = ok and _same(getattr(plan, "scope_district", None), screen["district"])
        if screen.get("stability"):
            ok = ok and bool(getattr(answer, "stability", None))
        if screen.get("mode") == "condition" and screen.get("conditions"):
            got = [(m.slug, c.comparator, float(c.value)) for m, c in getattr(plan, "conditions", []) or []]
            want = [(c["metric"], {">=": "≥", "<=": "≤"}.get(c["op"], c["op"]), float(c["value"])) for c in screen["conditions"]]
            ok = ok and sorted(got) == sorted(want)
        if screen.get("count_meeting") and screen.get("mode") == "condition":
            ok = ok and getattr(answer, "count_meeting", None) is not None
        checks["state_screen_ok"] = ok
    else:
        checks["state_screen_ok"] = None
    return checks
