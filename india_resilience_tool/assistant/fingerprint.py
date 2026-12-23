"""C-08 hazard fingerprint and C-09 all-hazard comparison (wave 3, design ``assistant/design_wave3.md``).

Ruling R-3 (decided 2026-12-10, ``docs/product_direction.md`` §7): one column per hazard family; each
cell holds the real value with its unit and, for banded metrics, the place's band on a fixed 1990-2010
national scale: quintiles 1-5 of the 1990-2010 values of all published places at the same level, plus
6 = beyond the 1990-2010 range (above the 99th percentile). A cell is marked when fewer than two thirds
of models fall in the median's band. Percentage indices, flood extent and sea level are values only.
Columns are never added together; there is no combined rank.

Missing data: a place without a published value gets no band and keeps its published reason (for
example the WBGT coverage gate); models without a value for the window are left out of the agreement
share. Units are the metric's own; the period value is the published period statistic of the models.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any, Optional

import numpy as np
import pandas as pd

from india_resilience_tool.assistant.catalogue import DEFAULTS, SEA_LEVEL_BLANK_NOTE, MetricEntry, selection_words

#: Columns in fixed order: (hazard family label, metric slug, banded). Heat is days at or above 35 °C; humid heat
#: and hot nights are added on request (R-3 point 6). Flood extent and sea level are off the colour scale (point 3).
COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("Heat", "txge35_extreme_heat_days", True),
    ("Heavy rain", "pr_max_5day_precip", True),
    ("Drought", "pr_consecutive_dry_days_lt1mm", True),
    ("Cold", "tnle10_cold_nights", True),
    ("River flooding", "jrc_flood_extent_rp100", False),
    ("Sea level", "relative_sea_level_change_mm", False),
)
#: Column ids shared with the wave 3 labels (``expect_fingerprint.columns``).
COLUMN_IDS = {"txge35_extreme_heat_days": "heat", "pr_max_5day_precip": "extreme_rainfall",
              "pr_consecutive_dry_days_lt1mm": "drought", "tnle10_cold_nights": "cold",
              "jrc_flood_extent_rp100": "river_flooding", "relative_sea_level_change_mm": "sea_level",
              "tasmin_tropical_nights_gt25": "hot_nights", "twb_annual_max": "humid_heat"}
#: The limits an all-hazard comparison names (closed vocabulary of the wave 3 labels).
CANNOT_TELL_IDS = ["local_drainage", "within_block_variation", "site_design"]
#: Columns a user may add by naming them (R-3 point 6).
ON_REQUEST: dict[str, tuple[str, str, bool]] = {
    "night-time heat": ("Hot nights", "tasmin_tropical_nights_gt25", True),
    "humid heat": ("Humid heat", "twb_annual_max", True),
}
def select_columns(catalogue: Any, extra_families: tuple[str, ...] | list[str] = (),
                   groups: Optional[set[str]] = None) -> list[tuple[str, str, bool]]:
    """The fingerprint columns: the R-3 columns in the catalogue, narrowed to hazard ``groups`` when given
    (heat, rain, drought, cold, sea; CHG-1185), plus hot nights and humid heat when their families are named
    (R-3 point 6). A narrowing that would leave no column keeps them all."""
    from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG
    from india_resilience_tool.assistant.need_finding import HAZARD_GROUPS

    def group(slug: str) -> Optional[str]:
        family = CARDS_BY_SLUG[slug].family if slug in CARDS_BY_SLUG else None
        return next((g.key for g in HAZARD_GROUPS if family in g.families), None)

    cols = [c for c in COLUMNS if c[1] in catalogue]
    if groups:
        cols = [c for c in cols if group(c[1]) in groups] or cols
    for family in extra_families:
        if family in ON_REQUEST and ON_REQUEST[family][1] in catalogue and ON_REQUEST[family] not in cols:
            cols.insert(1 if cols else 0, ON_REQUEST[family])
    return cols


BAND_WORDS = {1: "lowest fifth", 2: "second fifth", 3: "middle fifth", 4: "fourth fifth", 5: "highest fifth",
              6: "beyond the 1990-2010 range"}
AGREEMENT_SHARE = 2 / 3
BEYOND_PERCENTILE = 99.0
CANNOT_TELL = ("IRT cannot tell local conditions such as drainage, ground level, building design or the exact "
               "site inside a block: every value is for the whole block or district.")


@dataclass(frozen=True)
class BandEdges:
    """Fixed 1990-2010 edges for one metric and level: quintile edges and the beyond-range edge."""

    quintiles: tuple[float, float, float, float]
    beyond: float
    places: int

    def band(self, value: Optional[float]) -> Optional[int]:
        """1-5 by 1990-2010 quintile, 6 above the 99th percentile; None for a missing value."""
        if value is None or not np.isfinite(value):
            return None
        if value > self.beyond:
            return 6
        return 1 + sum(value > edge for edge in self.quintiles)


def band_edges(values: pd.Series) -> Optional[BandEdges]:
    """Edges from the 1990-2010 values of all published places; None with fewer than five values."""
    finite = pd.to_numeric(values, errors="coerce").dropna().astype(float)
    if len(finite) < 5:
        return None
    q = np.percentile(finite, [20, 40, 60, 80, BEYOND_PERCENTILE])
    return BandEdges((float(q[0]), float(q[1]), float(q[2]), float(q[3])), float(q[4]), int(len(finite)))


def agreement_share(model_values: list[float], edges: BandEdges, median_band: Optional[int]) -> Optional[float]:
    """Share of models whose own value falls in the median's band; None without models or a band."""
    values = [v for v in model_values if v is not None and np.isfinite(v)]
    if not values or median_band is None:
        return None
    return sum(edges.band(v) == median_band for v in values) / len(values)


@dataclass
class Cell:
    """One place and one hazard: the value, its band, the agreement share and any published blank reason."""

    hazard: str
    slug: str
    value: Optional[float]
    baseline: Optional[float]
    units: str
    banded: bool
    band: Optional[int] = None
    baseline_band: Optional[int] = None
    agreement: Optional[float] = None
    note: Optional[str] = None

    @property
    def marked(self) -> bool:
        """True when fewer than two thirds of models fall in the median's band (R-3 point 4)."""
        return self.agreement is not None and self.agreement < AGREEMENT_SHARE

    def text(self) -> str:
        """The cell as shown: value and unit, then the band in words (and a mark), or the blank reason."""
        if self.value is None:
            return self.note or "no published value"
        value = f"{self.value:.1f}".rstrip("0").rstrip(".") + f" {self.units}"
        if not self.banded or self.band is None:
            return value
        return value + f" ({BAND_WORDS[self.band]}" + (", models disagree on the band" if self.marked else "") + ")"


@dataclass
class FingerprintTable:
    """Rows of places, columns of hazards, with the selection and the level whose places set the bands."""

    places: list[Any]
    columns: list[tuple[str, str, bool]]
    cells: dict[tuple[str, str], Cell]
    scenario: str
    period: str
    statistic: str
    level: str
    notes: list[str] = field(default_factory=list)

    def structured(self, form: str = "table") -> dict[str, Any]:
        """The machine-readable fingerprint (``Answer.fingerprint``): columns, rows of cells with value, unit, band."""
        columns = [{"id": COLUMN_IDS.get(slug, slug), "metric": slug, "label": hazard, "on_scale": banded}
                   for hazard, slug, banded in self.columns]
        rows = []
        for place in self.places:
            cells = []
            for hazard, slug, _ in self.columns:
                cell = self.cells[(place.key, slug)]
                cells.append({"column": COLUMN_IDS.get(slug, slug), "value": cell.value,
                              "unit": cell.units if cell.value is not None else None,
                              "band": cell.band if cell.banded else None,
                              "agreement_marked": cell.marked if cell.banded else None,
                              "blank_reason": (cell.note or "no published value") if cell.value is None else None})
            rows.append({"place": place.label, "cells": cells})
        return {"form": form, "level": self.level, "statistic": self.statistic, "columns": columns, "rows": rows}

    def rows(self) -> list[dict[str, Any]]:
        """Table rows for display and CSV: one per place, one text cell per hazard."""
        out = []
        for place in self.places:
            row: dict[str, Any] = {"place": place.label}
            for hazard, slug, _ in self.columns:
                row[hazard] = self.cells[(place.key, slug)].text()
            out.append(row)
        return out


def direction_words(value: float, baseline: float, units: str) -> str:
    """Neutral direction words against 1990-2010: counts are "more" or "fewer", amounts "higher" or "lower".

    Never "better" or "an improvement": falling cold nights are "fewer than in 1990-2010" (user decision 2026-12-13).
    Compared at the one decimal shown.
    """
    shown, base = round(value, 1), round(baseline, 1)
    if shown == base:
        return "the same as"
    first = (units or "").replace("/", " ").split()
    counted = bool(first) and first[0] in ("days", "nights", "months", "events", "day", "night", "month", "event")
    if shown > base:
        return "more than" if counted else "higher than"
    return "fewer than" if counted else "lower than"


def single_place_sentences(table: FingerprintTable) -> list[str]:
    """Fixed-order sentences for one place (R-3: a single place gets sentences, not a grid)."""
    place = table.places[0]
    when = selection_words(table.scenario, table.period)
    unit_word = "blocks" if table.level == "block" else "districts"
    lines = []
    for hazard, slug, banded in table.columns:
        cell = table.cells[(place.key, slug)]
        if cell.value is None:
            lines.append(f"{hazard}: {cell.note or 'no published value'}.")
            continue
        value = f"{cell.value:.1f}".rstrip("0").rstrip(".")
        line = f"{hazard}: {value} {cell.units} in {when}"
        if cell.baseline is not None and slug not in ("jrc_flood_extent_rp100",):
            base = f"{cell.baseline:.1f}".rstrip("0").rstrip(".")
            line += f", {direction_words(cell.value, cell.baseline, cell.units)} {base} {cell.units} in 1990-2010"
        if banded and cell.band is not None:
            line += (f"; that is in the {BAND_WORDS[cell.band]} of Indian {unit_word} as they were in 1990-2010"
                     if cell.band < 6 else f"; that is beyond the range Indian {unit_word} had in 1990-2010")
            if cell.marked:
                line += " (the climate models disagree on this band)"
        lines.append(line + ".")
    return lines


def comparison_lines(table: FingerprintTable, agreement: dict[str, Optional[float]]) -> list[str]:
    """Per hazard: which place is higher, by how much, and how many models agree on that order (no combined rank).

    ``agreement`` maps a slug to the share of models giving the same order as the medians (two places only).
    """
    lines = []
    for hazard, slug, _ in table.columns:
        cells = [(p, table.cells[(p.key, slug)]) for p in table.places]
        known = [(p, c) for p, c in cells if c.value is not None]
        if len(known) < 2:
            continue
        ordered = sorted(known, key=lambda pc: pc[1].value, reverse=True)
        (top, top_cell), (low, low_cell) = ordered[0], ordered[-1]
        units = top_cell.units
        if top_cell.value == low_cell.value:
            lines.append(f"{hazard}: the same in every place ({top_cell.value:g} {units}).")
            continue
        name = lambda p: p.block or p.district  # noqa: E731 - short local label
        line = (f"{hazard}: highest in {name(top)} ({top_cell.value:.1f} {units}), lowest in {name(low)} "
                f"({low_cell.value:.1f} {units})")
        share = agreement.get(slug)
        if share is not None:
            line += f"; {round(share * 100)}% of the climate models give the same order"
        lines.append(line + ".")
    return lines


class FingerprintBuilder:
    """Builds fingerprint tables from the published masters, with band edges cached per metric and level."""

    def __init__(self, reader: Any, catalogue: dict[str, MetricEntry]) -> None:
        self.reader = reader
        self.catalogue = catalogue
        self._edges: dict[tuple[str, str], Optional[BandEdges]] = {}
        self._lock = threading.Lock()

    def edges(self, slug: str, level: str, statistic: str = DEFAULTS["statistic"]) -> Optional[BandEdges]:
        """1990-2010 edges over all published places at ``level`` (cached; one computation at a time).

        Temperature metrics recompute their medians without the excluded models, about 25 s for all blocks,
        so ``warm`` computes the edges in the background when the assistant starts.
        """
        key = (slug, level)
        with self._lock:
            if key not in self._edges:
                entry = self.catalogue[slug]
                frame = self.reader.master(slug, None, level=level)
                column = entry.column(DEFAULTS["baseline_scenario"], DEFAULTS["baseline_period"], statistic)
                self._edges[key] = band_edges(frame[column]) if column in frame else None
            return self._edges[key]

    def warm(self) -> None:
        """Compute the band edges of every banded column at both levels (run on a background thread)."""
        for level in ("block", "district"):
            for _, slug, banded in [*COLUMNS, *ON_REQUEST.values()]:
                if banded and slug in self.catalogue:
                    try:
                        self.edges(slug, level)
                    except (FileNotFoundError, KeyError, ValueError, OSError):
                        continue

    def columns(self, extra_families: tuple[str, ...] = (),
                groups: Optional[set[str]] = None) -> list[tuple[str, str, bool]]:
        """The R-3 columns in the catalogue, narrowed to ``groups``, plus on-request families the user named."""
        return select_columns(self.catalogue, extra_families, groups)

    def model_period_values(self, slug: str, places: list[Any], scenario: str, period: str) -> dict[str, list[float]]:
        """Each place's per-model period means for one window (the models the published median uses)."""
        level = places[0].level
        out: dict[str, list[float]] = {}
        for state in dict.fromkeys(p.state for p in places):
            frame = self.reader.model_windows(slug, state=state, scenario=scenario, period=period, level=level)
            if frame.empty:
                continue
            key = f"{level}_key"
            wanted = {p.key for p in places if p.state == state}
            means = frame[frame[key].isin(wanted)].groupby([key, "model"])["value"].mean()
            for (place_key, _), value in means.items():
                out.setdefault(place_key, []).append(float(value))
        return out

    def build(self, places: list[Any], *, scenario: str, period: str, statistic: str = DEFAULTS["statistic"],
              extra_families: tuple[str, ...] = (), with_agreement: bool = True,
              groups: Optional[set[str]] = None) -> FingerprintTable:
        """The fingerprint for ``places`` (all at one level) for the chosen selection."""
        level = places[0].level
        columns = self.columns(extra_families, groups)
        cells: dict[tuple[str, str], Cell] = {}
        notes: list[str] = []
        for hazard, slug, banded in columns:
            entry = self.catalogue[slug]
            snapshot = entry.is_snapshot
            column = (entry.column(*sorted(entry.selections)[0]) if snapshot
                      else entry.column(scenario, period, statistic))
            base_column = None if snapshot else entry.column(DEFAULTS["baseline_scenario"],
                                                             DEFAULTS["baseline_period"], statistic)
            edges = self.edges(slug, level, statistic) if banded else None
            models = (self.model_period_values(slug, places, scenario, period)
                      if banded and with_agreement and entry.has_yearly_models else {})
            for place in places:
                value = baseline = None
                note = None
                try:
                    frame = self.reader.master(slug, place.state, level=level)
                    row = frame[frame[place.key_column] == place.key]
                except FileNotFoundError:
                    row = pd.DataFrame()
                if not row.empty:
                    record = row.iloc[0]
                    value = _num(record.get(column))
                    baseline = _num(record.get(base_column)) if base_column else None
                    if value is None and "exclusion_reason" in record:
                        from india_resilience_tool.assistant.operations import exclusion_note
                        note = exclusion_note(record)
                if value is None and note is None and slug == "relative_sea_level_change_mm":
                    note = SEA_LEVEL_BLANK_NOTE
                cell = Cell(hazard, slug, value, baseline, unit_word(slug, entry.units),
                            banded and edges is not None, note=note)
                if cell.banded:
                    cell.band = edges.band(value)
                    cell.baseline_band = edges.band(baseline)
                    cell.agreement = agreement_share(models.get(place.key, []), edges, cell.band)
                cells[(place.key, slug)] = cell
        if any(c.marked for c in cells.values()):
            notes.append("A marked cell means fewer than two thirds of the climate models put the place in the same "
                         "band as their median.")
        notes.append("Bands are fixed fifths of the 1990-2010 values of all published "
                     f"{'blocks' if level == 'block' else 'districts'} in India, plus 'beyond the 1990-2010 range' "
                     "above the top 1 %; a high band means high nationally, not dangerous. Hazards are never added "
                     "together.")
        return FingerprintTable(list(places), columns, cells, scenario, period, statistic, level, notes)

    def order_agreement(self, table: FingerprintTable) -> dict[str, Optional[float]]:
        """For two places: per banded hazard, the share of models whose paired difference has the medians' sign."""
        if len(table.places) != 2:
            return {}
        a, b = table.places
        out: dict[str, Optional[float]] = {}
        for _, slug, banded in table.columns:
            ca, cb = table.cells[(a.key, slug)], table.cells[(b.key, slug)]
            if not banded or ca.value is None or cb.value is None or ca.value == cb.value:
                continue
            if not self.catalogue[slug].has_yearly_models:
                continue
            values = self._paired(slug, table.places, table.scenario, table.period)
            pairs = [va - vb for va, vb in values]
            if pairs:
                sign = np.sign(ca.value - cb.value)
                out[slug] = sum(np.sign(d) == sign for d in pairs) / len(pairs)
        return out

    def _paired(self, slug: str, places: list[Any], scenario: str, period: str) -> list[tuple[float, float]]:
        level = places[0].level
        frames = [self.reader.model_windows(slug, state=state, scenario=scenario, period=period, level=level)
                  for state in dict.fromkeys(p.state for p in places)]
        frames = [f for f in frames if not f.empty]
        if not frames:
            return []
        frame = pd.concat(frames, ignore_index=True)
        key = f"{level}_key"
        means = frame.groupby([key, "model"])["value"].mean().unstack(0)
        a, b = places[0].key, places[1].key
        if a not in means or b not in means:
            return []
        both = means[[a, b]].dropna()
        return [(float(x), float(y)) for x, y in both.itertuples(index=False)]


def unit_word(slug: str, units: str) -> str:
    """'nights' for night counts, else 'days' for day counts, else the metric's unit."""
    from india_resilience_tool.assistant.plain_labels import PLAIN_LABELS
    counts = PLAIN_LABELS[slug].counts if slug in PLAIN_LABELS else ""
    if units == "days" and counts.startswith("nights"):
        return "nights"
    return "days" if units == "days" else units


def _num(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if np.isfinite(number) else None
