"""Read-only access to the published bundle for the assistant (district level).

Paths follow ``india_resilience_tool.data.optimized_bundle``; the bundle root is passed in
so tests can point at a synthetic bundle. Nothing here writes to the bundle.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Optional

import pandas as pd

from india_resilience_tool.utils.naming import alias


@dataclass(frozen=True)
class Place:
    """A canonical district."""

    state: str
    district: str
    key: str

    @property
    def label(self) -> str:
        """Human-readable name."""
        return f"{self.district}, {self.state}"


class BundleReader:
    """Cached reader over ``<bundle_root>/metrics/<slug>/...`` district files."""

    def __init__(self, bundle_root: Path) -> None:
        self.bundle_root = Path(bundle_root)

    def _state_file(self, slug: str, family: str, state: str, *, level: str = "district") -> Path:
        return self.bundle_root / "metrics" / slug / family / "admin" / level / f"state={state}.parquet"

    def states(self, slug: str, *, level: str = "district") -> list[str]:
        """States with a published master for ``slug`` at the requested level."""
        folder = self._state_file(slug, "masters", "", level=level).parent
        return sorted(path.stem.split("=", 1)[1] for path in folder.glob("state=*.parquet"))

    def master(self, slug: str, state: Optional[str] = None, *, level: str = "district") -> pd.DataFrame:
        """Administrative master rows for one state, or all published states."""
        if state is not None:
            return _read(self._state_file(slug, "masters", state, level=level))
        frames = [self.master(slug, name, level=level) for name in self.states(slug, level=level)]
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    def yearly_ensemble(self, slug: str, place: Place) -> pd.DataFrame:
        """Yearly ensemble mean/median for one district (all scenarios)."""
        frame = _read(self._state_file(slug, "yearly_ensemble", place.state))
        return frame[frame["district_key"] == place.key].copy()

    def yearly_models(self, slug: str, place: Place) -> pd.DataFrame:
        """Yearly per-model values for one district (all scenarios)."""
        frame = _read(self._state_file(slug, "yearly_models", place.state))
        return frame[frame["district_key"] == place.key].copy()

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
        directory = self._state_file(slug, "yearly_models", "", level=level).parent
        files = ([self._state_file(slug, "yearly_models", state, level=level)] if state
                 else sorted(directory.glob("state=*.parquet")))
        frames = [pd.read_parquet(path, columns=columns, filters=filters) for path in files if path.is_file()]
        frames = [frame for frame in frames if not frame.empty]
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=columns)

    def places(self, slug: str) -> list[Place]:
        """Every district published for ``slug``."""
        frame = self.master(slug)
        if frame.empty:
            return []
        keys = frame["district_key"] if "district_key" in frame else (
            frame["state"].map(alias) + "|" + frame["district"].map(alias))
        return [Place(str(s), str(d), str(k)) for s, d, k in zip(frame["state"], frame["district"], keys)]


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
    if "," in query and not state_hint:
        district_part, state_part = (part.strip() for part in query.split(",", 1))
        if alias(state_part) in {alias(p.state) for p in places}:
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
