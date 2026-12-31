"""Read-only access to the published bundle for the assistant (district level).

Paths follow ``india_resilience_tool.data.optimized_bundle``; the bundle root is passed in
so tests can point at a synthetic bundle. Nothing here writes to the bundle.
"""

from __future__ import annotations

import difflib
import functools
import logging
import threading
import re
import time
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Optional, Sequence

import pandas as pd

from india_resilience_tool.analysis.area_weighting import weighted_state_mean, with_area_weights
from india_resilience_tool.assistant.catalogue import missing_columns
from india_resilience_tool.assistant.model_policy import excluded_models
from india_resilience_tool.assistant.sources import DataSources, resolve_sources
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG
from india_resilience_tool.utils.naming import alias

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class Place:
    """A canonical district, or a block when ``block`` is set (gap fix 3); ``key`` is its admin key."""

    state: str
    district: str
    key: str
    block: Optional[str] = None

    @property
    def level(self) -> str:
        """``block`` or ``district``."""
        return "block" if self.block else "district"

    @property
    def key_column(self) -> str:
        """The master column holding this place's key."""
        return f"{self.level}_key"

    @property
    def label(self) -> str:
        """Human-readable name; a block names its district too."""
        if self.block:
            return f"{self.block} block, {self.district} district, {self.state}"
        return f"{self.district}, {self.state}"


_TIMING = threading.local()


def _timed(method):
    """Add a public read's wall time to ``BundleReader.read_seconds`` (outermost call only).

    Only reads on the thread that answers are counted; the fingerprint's background edge computation
    (wave 3) runs on its own thread and is not part of any answer's read time.
    """
    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        if getattr(_TIMING, "active", False):
            return method(self, *args, **kwargs)
        _TIMING.active, started = True, time.perf_counter()
        try:
            return method(self, *args, **kwargs)
        finally:
            _TIMING.active = False
            if threading.current_thread().name != "irt-fingerprint-edges":
                self.read_seconds += time.perf_counter() - started
    return wrapper


class BundleReader:
    """Cached reader over ``<bundle_root>/metrics/<slug>/...`` district files."""

    def __init__(self, bundle_root: "Path | DataSources", *, check_columns: bool = False) -> None:
        """
        Args:
            bundle_root: Resolved sources, or a bundle path resolved the same way (CHG-1046).
            check_columns: Check each master against the catalogue's published-selection
                mapping when it is first read, and fail loudly on a mismatch (CHG-1064).
        """
        self.sources = bundle_root if isinstance(bundle_root, DataSources) else resolve_sources(Path(bundle_root))
        self.bundle_root = self.sources.bundle_root
        self.check_columns = check_columns
        self._checked: set[tuple[str, str, str]] = set()
        self._recomputed: dict[tuple[str, str, str], pd.DataFrame] = {}
        self._areas: dict[str, dict[str, float]] = {}  # per state, for state_average
        #: Seconds spent in public reads since construction (CHG-1023 stage timing).
        self.read_seconds = 0.0

    def _state_file(self, slug: str, family: str, state: str, *, level: str = "district") -> Path:
        # Permitted metrics only (CHG-1013); the path is built by DataSources (CHG-1046).
        return self.sources.metric_file(slug, family, state, level)

    def states(self, slug: str, *, level: str = "district") -> list[str]:
        """States with a published master for ``slug``, limited to the published geometry."""
        return self.sources.states(slug, "masters", level)

    @_timed
    def master(self, slug: str, state: Optional[str] = None, *, level: str = "district") -> pd.DataFrame:
        """Administrative master rows for one state, or all published states.

        For metrics with excluded models (CHG-1001), the mean, median and model-count
        columns are recomputed from the remaining models' yearly values. Other statistic
        columns cannot be recomputed and are dropped.
        """
        if state is not None:
            return _display_scaled(slug, self._master_values(slug, state, level))
        frames = [self.master(slug, name, level=level) for name in self.states(slug, level=level)]
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    @_timed
    def state_average(self, slug: str, state: str, columns: Sequence[str]) -> tuple[pd.Series, int]:
        """The mean of a state's district values in each column, weighted by area, and how many districts have one.

        The values are those ``master`` gives, so a state rests on the same climate models as its districts (CHG-1328,
        review B2). IRT's published ``state_values`` are made the same way but still hold the excluded models; without
        an exclusion the two are equal (checked 2026-12-30: 36 states, 9 headline measures, every selection). A column
        with no value in any district is missing, never zero.
        """
        if state not in self._areas:
            self._areas[state] = self.sources.district_areas(state)
        frame = self.master(slug, state)
        frame = with_area_weights(frame.assign(area_m2=frame["district_key"].map(self._areas[state])))
        averages = {column: weighted_state_mean(frame, column) for column in columns}
        return (pd.Series({column: value for column, (value, _) in averages.items()}, dtype=float),
                max(count for _, count in averages.values()))

    def _master_values(self, slug: str, state: str, level: str) -> pd.DataFrame:
        """One state's master as published, or recomputed without excluded models (CHG-1001)."""
        path = self._state_file(slug, "masters", state, level=level)
        if self.check_columns and (slug, state, level) not in self._checked:
            missing = missing_columns(slug, _read(path).columns)
            if missing:
                raise ValueError(
                    f"The published {slug} master for {state} ({level}) lacks {len(missing)} column(s) the "
                    f"catalogue expects, e.g. {missing[0]}; update catalogue.published_selections (CHG-1064)")
            self._checked.add((slug, state, level))
        excluded = excluded_models(slug)
        if not excluded:
            return _read(path)
        cache_key = (slug, state, level)
        if cache_key not in self._recomputed:
            annual_path = self._state_file(slug, "yearly_models", state, level=level)
            if not annual_path.is_file() and self._published_without(slug, state, excluded):
                self._recomputed[cache_key] = _read(path)
                return self._recomputed[cache_key]
            if not annual_path.is_file():
                raise FileNotFoundError(
                    f"Cannot exclude {', '.join(sorted(excluded))} from {slug}: no per-model yearly values "
                    f"at {annual_path}")
            # Read the model column unfiltered: an empty state file stores it as null type.
            models = pd.read_parquet(annual_path, columns=["model"])["model"]
            if not models.isin(excluded).any():  # Already published without these models.
                self._recomputed[cache_key] = _read(path)
            else:
                self._recomputed[cache_key] = recompute_master(
                    _read(path), pd.read_parquet(annual_path, columns=[f"{level}_key", "model", "scenario",
                                                                        "year", "value"]),
                    key=f"{level}_key", excluded=excluded)
        return self._recomputed[cache_key]

    def _published_without(self, slug: str, state: str, excluded: frozenset[str]) -> bool:
        """Whether a level without per-model files may be read as published (CHG-1331).

        Block aridity has no per-model yearly file. Its district file shows whether the release still holds the excluded
        models. When it does, the block values cannot be corrected here; they are read as published, with a warning.
        """
        district = self._state_file(slug, "yearly_models", state)
        if not district.is_file():
            return False
        if pd.read_parquet(district, columns=["model"])["model"].isin(excluded).any():
            LOGGER.warning("%s block values for %s still include %s: no per-model block file to correct them with",
                           slug, state, ", ".join(sorted(excluded)))
        return True

    @_timed
    def yearly_ensemble(self, slug: str, place: Place) -> pd.DataFrame:
        """Yearly ensemble mean/median for one district (all scenarios).

        Recomputed from the remaining models when an excluded model is present for ``slug``.
        """
        excluded = excluded_models(slug)
        raw = _read(self._state_file(slug, "yearly_models", place.state)) if excluded else None
        if raw is not None and raw.loc[raw["district_key"] == place.key, "model"].isin(excluded).any():
            models = self.yearly_models(slug, place)
            values = models.groupby(["scenario", "year"])["value"].agg(["mean", "median"]).reset_index()
            values["district_key"] = place.key
            return values[["year", "mean", "median", "scenario", "district_key"]]
        frame = _read(self._state_file(slug, "yearly_ensemble", place.state))
        return frame[frame["district_key"] == place.key].copy()

    @_timed
    def yearly_models(self, slug: str, place: Place) -> pd.DataFrame:
        """Yearly per-model values for one district (all scenarios), without excluded models."""
        frame = _read(self._state_file(slug, "yearly_models", place.state))
        frame = frame[frame["district_key"] == place.key]
        return frame[~frame["model"].isin(excluded_models(slug))].copy()

    @_timed
    def model_windows(self, slug: str, *, state: Optional[str], scenario: str,
                      period: str, baseline_period: Optional[str] = None, level: str = "district") -> pd.DataFrame:
        """Read only the annual model fields and windows needed for a shortlist."""
        columns = [f"{level}_key", "model", "scenario", "year", "value"]
        windows = [(scenario, period)]
        if baseline_period:
            windows.append(("historical", baseline_period))
        filters = []
        for experiment, window in windows:
            start, end = map(int, window.split("-"))
            filters.append([("scenario", "==", experiment), ("year", ">=", start), ("year", "<=", end)])
        files = [self._state_file(slug, "yearly_models", name, level=level)
                 for name in ([state] if state else self.sources.states(slug, "yearly_models", level))]
        excluded = excluded_models(slug)
        frames = [pd.read_parquet(path, columns=columns, filters=filters) for path in files if path.is_file()]
        # Filter models after reading: an empty state file stores ``model`` as null type,
        # which a parquet string filter rejects.
        frames = [frame[~frame["model"].isin(excluded)] for frame in frames]
        frames = [frame for frame in frames if not frame.empty]
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=columns)

    def blocks(self, slug: Optional[str] = None) -> list[Place]:
        """Every published block: from the block geometry, else from ``slug``'s block masters (gap fix 3)."""
        named = self.sources.blocks()
        if named:
            return [Place(state, district, key, block=block) for state, district, block, key in named]
        if slug is None:
            return []
        frame = self.master(slug, level="block")
        if frame.empty:
            return []
        return [Place(str(s), str(d), str(k), block=str(b))
                for s, d, b, k in zip(frame["state"], frame["district"], frame["block"], frame["block_key"])]

    def places(self, slug: Optional[str] = None) -> list[Place]:
        """Every published district: from the published geometry (CHG-1065), else from ``slug``'s masters.

        The geometry is the published list of districts, so a district missing from one
        metric is still recognised by name. Bundles without geometry (test fixtures) fall
        back to the masters of ``slug``.
        """
        named = self.sources.districts()
        if named:
            return [Place(state, district, key) for state, district, key in named]
        if slug is None:
            return []
        frame = self.master(slug)
        if frame.empty:
            return []
        keys = frame["district_key"] if "district_key" in frame else (
            frame["state"].map(alias) + "|" + frame["district"].map(alias))
        return [Place(str(s), str(d), str(k)) for s, d, k in zip(frame["state"], frame["district"], keys)]


_RECOMPUTED_STATISTICS = ("mean", "median")


def _display_scaled(slug: str, master: pd.DataFrame) -> pd.DataFrame:
    """Apply the registry's display scale to value columns (flood extent: fraction to %)."""
    scale = getattr(METRICS_BY_SLUG[slug], "display_scale", None)
    if scale in (None, 1, 1.0):
        return master
    scaled = master.copy()
    for column in scaled.columns:
        parts = column.split("__")
        if len(parts) == 4 and parts[3] in _RECOMPUTED_STATISTICS:
            scaled[column] = pd.to_numeric(scaled[column], errors="coerce") * float(scale)
    return scaled


def recompute_master(master: pd.DataFrame, annual: pd.DataFrame, *, key: str,
                     excluded: frozenset[str]) -> pd.DataFrame:
    """Recompute master period statistics without ``excluded`` models (CHG-1001).

    Follows the published rule: a model contributes the mean of its yearly values in a
    period only when every year of the period is present and finite; the period mean and
    median are taken across contributing models. A unit with no contributing model gets a
    missing value (never zero). ``n_models`` columns are recounted. Other statistic
    columns are dropped because they cannot be recomputed here.

    Args:
        master: Published master rows with ``{prefix}__{scenario}__{period}__{stat}`` columns.
        annual: Per-model yearly values with ``key``, ``model``, ``scenario``, ``year``, ``value``.
        key: Unit identifier column, e.g. ``district_key``.
        excluded: Models to leave out.
    """
    result = master.copy()
    annual = annual[~annual["model"].isin(excluded)]
    by_window: dict[tuple[str, str], list[tuple[str, str]]] = {}
    for column in master.columns:
        parts = column.split("__")
        if len(parts) != 4:
            continue
        _, scenario, period, statistic = parts
        if statistic in _RECOMPUTED_STATISTICS or statistic == "n_models":
            by_window.setdefault((scenario, period), []).append((column, statistic))
        else:
            result = result.drop(columns=column)
    units = result[key]
    for (scenario, period), columns in by_window.items():
        start, end = (int(year) for year in period.split("-"))
        window = annual[(annual["scenario"] == scenario) & annual["year"].between(start, end)]
        grouped = window.groupby([key, "model"])["value"]
        complete = grouped.count() == end - start + 1
        means = grouped.mean()[complete]
        for column, statistic in columns:
            if statistic == "n_models":
                result[column] = units.map(means.groupby(level=0).size()).fillna(0).astype(int)
            else:
                result[column] = units.map(means.groupby(level=0).agg(statistic)).astype(float)
    return result


@lru_cache(maxsize=256)
def _read(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"Published file not found: {path}")
    return pd.read_parquet(path)


@dataclass(frozen=True)
class PlaceMatch:
    """Result of resolving a place name."""

    query: str
    matches: tuple[Place, ...]
    kind: str  # "district", "state", "none"


def resolve_place(query: str, places: list[Place], state_hint: Optional[str] = None) -> PlaceMatch:
    """Resolve a district or state name to canonical places.

    Exact normalised matches win; a state name returns every district in that state. More
    than one district match means the name is ambiguous and the caller must ask.
    """
    query = re.sub(r"(\w)['’]s\b", r"\1", query.strip())  # "Patna's" names Patna
    query = re.sub(r"\s+district$", "", query, flags=re.IGNORECASE)  # "Nagpur district" names Nagpur
    if "," in query:
        # "Nagpur, Maharashtra" (a plan's own place label, copied into a follow-up) also resolves when a state
        # is already known, as long as the two agree (gap fix 2: block rankings always carry a state).
        district_part, state_part = (part.strip() for part in query.split(",", 1))
        if (alias(state_part) in {alias(p.state) for p in places}
                and (not state_hint or alias(state_part) == alias(state_hint))):
            query, state_hint = district_part, state_part
    wanted = alias(query)
    hint = alias(state_hint) if state_hint else None
    state_names = {alias(p.state): p.state for p in places}
    if wanted in state_names and not hint:
        state = state_names[wanted]
        return PlaceMatch(query, tuple(p for p in places if p.state == state), "state")
    pool = [p for p in places if not hint or alias(p.state) == hint]
    exact = tuple(p for p in pool if alias(p.district) == wanted)
    if exact:
        return PlaceMatch(query, exact, "district")
    compact = wanted.replace(" ", "")
    loose = tuple(p for p in pool if alias(p.district).replace(" ", "") == compact)
    if loose:
        return PlaceMatch(query, loose, "district")
    # Partial name at a word boundary ("Bengaluru" -> "Bengaluru Urban"). Several matches are
    # returned as an ambiguity for the caller to ask about, never chosen silently (CHG-0861).
    prefix = tuple(p for p in pool if alias(p.district).startswith(wanted + " "))
    return PlaceMatch(query, prefix, "district" if prefix else "none")


def resolve_block(query: str, blocks: list[Place], state_hint: Optional[str] = None) -> PlaceMatch:
    """Resolve a block name to published blocks (gap fix 3).

    Accepts "Hingna", "Hingna block", "Hingna, Nagpur", "Hingna block, Nagpur district, Maharashtra" (a block
    place's own label). Exact normalised names win, then names equal without spaces ("Cuttack Sadar" ->
    "Cuttacksadar"), then a name at a word boundary. More than one match (a block name used in several
    districts) is an ambiguity for the caller to ask about, never chosen silently.
    """
    parts = [part.strip() for part in re.sub(r"(\w)['’]s\b", r"\1", query.strip()).split(",")]
    name = re.sub(r"\s+block$", "", parts[0], flags=re.IGNORECASE)
    states = {alias(p.state) for p in blocks}
    district_hint = None
    for part in parts[1:]:
        if alias(part) in states:
            state_hint = part
        else:
            district_hint = re.sub(r"\s+district$", "", part, flags=re.IGNORECASE)
    pool = [p for p in blocks if (not state_hint or alias(p.state) == alias(state_hint))
            and (not district_hint or alias(p.district) == alias(district_hint))]
    wanted = alias(name)
    for test in (lambda b: b == wanted, lambda b: b.replace(" ", "") == wanted.replace(" ", ""),
                 lambda b: b.startswith(wanted + " ")):
        found = tuple(p for p in pool if test(alias(p.block or "")))
        if found:
            return PlaceMatch(name, found, "block")
    return PlaceMatch(name, (), "none")


#: Similarity a misspelt name needs to match a published one (S3, CHG-1164). "Kolkatta" -> "Kolkata" is 0.93,
#: "Ahmedabad" -> "Ahmadabad" 0.89; shorter names than ``FUZZY_MIN_LENGTH`` are never matched loosely.
FUZZY_CUTOFF = 0.85
FUZZY_MIN_LENGTH = 5


def close_names(query: str, names: list[str], *, cutoff: float = FUZZY_CUTOFF) -> list[str]:
    """Published names that a misspelt ``query`` most likely means, best first (S3, CHG-1164).

    Typo tolerance only where code owns the vocabulary (plan principle P6): place and state names. The
    caller uses a single clear candidate and says so in the answer, and asks when several are close.
    A candidate counts as clear when it beats the next by at least 0.05.
    """
    wanted = alias(query)
    if len(wanted.replace(" ", "")) < FUZZY_MIN_LENGTH:
        return []
    scored = sorted(((difflib.SequenceMatcher(None, wanted, alias(name)).ratio(), name) for name in set(names)),
                    reverse=True)
    close = [(score, name) for score, name in scored if score >= cutoff]
    if len(close) >= 2 and close[0][0] - close[1][0] >= 0.05:
        return [close[0][1]]
    return [name for _, name in close]


def spelling_candidates(query: str, names: list[str], *, cutoff: float = FUZZY_CUTOFF) -> list[str]:
    """Every published name at least ``cutoff`` similar to ``query``, best first (CHG-1206).

    Unlike ``close_names`` this never narrows to one "clear" winner: the caller offers all of them as options
    and does not choose (Chakan scored 0.91 against Chaka block and was used silently, PD-02).
    """
    wanted = alias(query)
    if len(wanted.replace(" ", "")) < FUZZY_MIN_LENGTH:
        return []
    scored = sorted(((difflib.SequenceMatcher(None, wanted, alias(name)).ratio(), name) for name in set(names)),
                    key=lambda pair: (-pair[0], pair[1]))
    return [name for score, name in scored if score >= cutoff]


def names_containing_word(query: str, names: list[str]) -> list[str]:
    """Published names that contain ``query`` as a whole word but are longer ("Siang" -> "East Siang"; CHG-1206)."""
    wanted = alias(query)
    if not wanted:
        return []
    pattern = re.compile(rf"(?<![a-z0-9]){re.escape(wanted)}(?![a-z0-9])")
    return sorted({name for name in names if alias(name) != wanted and pattern.search(alias(name))})

