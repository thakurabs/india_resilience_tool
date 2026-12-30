"""Where Ask IRT reads data: one place that resolves roots and builds every path (CHG-1046).

Ask IRT reads only two locations, both resolved once when the assistant starts:

- the published bundle (``processed_optimised``): ``IRT_PROCESSED_OPTIMISED_ROOT``, else
  ``IRT_DATA_DIR/processed_optimised``, else ``<projects>/irt_data/processed_optimised``
  (``data.optimized_bundle.resolve_optimized_bundle_root``), or an explicit root;
- the optional daily series: an explicit root, else ``IRT_ASSISTANT_DAILY_DIR``, else
  ``<bundle>/daily_series``. Daily analyses are off when that folder has no ``manifest.json``,
  and the startup report says so.

It never reads the pipeline's ``processed`` tree, raw model files or documents. Metric files are
``metrics/<slug>/<family>/admin/<level>/state=<State>.parquet`` and only metrics published in the
web tool are allowed (CHG-1013). States come from the published geometry
(``geometry/admin/<level>/state=*.geojson``); a metric file for any other state is reported and
ignored. A bundle without geometry (test fixtures) falls back to the metric files and says so.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from india_resilience_tool.assistant.permitted_metrics import require_permitted

FAMILIES = ("masters", "yearly_ensemble", "yearly_models")
LEVELS = ("district", "block")
DAILY_ENV = "IRT_ASSISTANT_DAILY_DIR"


def _state_names(folder: Path, suffix: str) -> list[str]:
    return sorted(path.name[len("state="):-len(suffix)] for path in folder.glob(f"state=*{suffix}"))


@dataclass
class DataSources:
    """Resolved data roots and the only functions that build paths to published files."""

    bundle_root: Path
    daily_root: Optional[Path]
    daily_origin: str
    bundle_version: Optional[int] = None
    geometry_states: dict[str, tuple[str, ...]] = field(default_factory=dict)
    ignored_files: list[str] = field(default_factory=list)

    @property
    def daily_installed(self) -> bool:
        """True when the daily folder holds a manifest."""
        return self.daily_root is not None and (self.daily_root / "manifest.json").is_file()

    def manifest_path(self) -> Path:
        """The published bundle manifest."""
        return self.bundle_root / "bundle_manifest.json"

    def block_geometry_files(self) -> list[Path]:
        """The published block polygon files (``geometry/admin/block/state=*.geojson``), for site placement (C-07)."""
        folder = self.bundle_root / "geometry" / "admin" / "block"
        return [folder / f"state={state}.geojson" for state in self.geometry_states.get("block", ())]

    def metric_dir(self, slug: str, family: str, level: str = "district") -> Path:
        """Folder holding one metric family's state files (permitted metrics only)."""
        require_permitted(slug)
        if family not in FAMILIES or level not in LEVELS:
            raise ValueError(f"Unknown metric family or level: {family!r}, {level!r}")
        return self.bundle_root / "metrics" / slug / family / "admin" / level

    def metric_file(self, slug: str, family: str, state: str, level: str = "district") -> Path:
        """One state's file for a metric family."""
        return self.metric_dir(slug, family, level) / f"state={state}.parquet"

    def states(self, slug: str, family: str = "masters", level: str = "district") -> list[str]:
        """States with a published file, limited to the published geometry when it exists."""
        found = _state_names(self.metric_dir(slug, family, level), ".parquet")
        allowed = self.geometry_states.get(level)
        if allowed is None:
            return found
        stray = [state for state in found if state not in allowed]
        for state in stray:
            note = f"{slug}/{family}/{level}/state={state}.parquet"
            if note not in self.ignored_files:
                self.ignored_files.append(note)
        return [state for state in found if state in allowed]

    def districts(self) -> list[tuple[str, str, str]]:
        """``(state, district, district_key)`` for every district in the published geometry (CHG-1065).

        Reads only the feature properties of ``geometry/admin/district/state=*.geojson``.
        Returns ``[]`` when the bundle has no district geometry.

        Raises:
            ValueError: when a feature lacks ``district_name`` or ``district_key``.
        """
        rows: list[tuple[str, str, str]] = []
        folder = self.bundle_root / "geometry" / "admin" / "district"
        for state in self.geometry_states.get("district", ()):
            path = folder / f"state={state}.geojson"
            features = json.loads(path.read_text(encoding="utf-8")).get("features") or []
            for feature in features:
                props = feature.get("properties") or {}
                if not props.get("district_name") or not props.get("district_key"):
                    raise ValueError(f"A district in {path.name} lacks district_name or district_key")
                rows.append((state, str(props["district_name"]), str(props["district_key"])))
        return rows

    def district_areas(self, state: str) -> dict[str, float]:
        """``district_key`` -> area in m² of each district of ``state`` in the published geometry (CHG-1328).

        Raises:
            ValueError: when a district lacks a positive ``area_m2``: an average weighted by area would leave it out
                unseen.
        """
        path = self.bundle_root / "geometry" / "admin" / "district" / f"state={state}.geojson"
        areas: dict[str, float] = {}
        for feature in json.loads(path.read_text(encoding="utf-8")).get("features") or []:
            props = feature.get("properties") or {}
            if not props.get("district_key") or not float(props.get("area_m2") or 0) > 0:
                raise ValueError(f"A district in {path.name} lacks district_key or a positive area_m2")
            areas[str(props["district_key"])] = float(props["area_m2"])
        return areas

    def blocks(self) -> list[tuple[str, str, str, str]]:
        """``(state, district, block, block_key)`` for every block in the published geometry (gap fix 3).

        Reads ``geometry/admin/block/state=*.geojson``; returns ``[]`` when the bundle has no block geometry.

        Raises:
            ValueError: when a feature lacks ``block_name`` or ``block_key``.
        """
        rows: list[tuple[str, str, str, str]] = []
        folder = self.bundle_root / "geometry" / "admin" / "block"
        for state in self.geometry_states.get("block", ()):
            path = folder / f"state={state}.geojson"
            for feature in json.loads(path.read_text(encoding="utf-8")).get("features") or []:
                props = feature.get("properties") or {}
                if not props.get("block_name") or not props.get("block_key"):
                    raise ValueError(f"A block in {path.name} lacks block_name or block_key")
                rows.append((state, str(props.get("district_name") or ""), str(props["block_name"]),
                             str(props["block_key"])))
        return rows

    def describe(self) -> dict[str, Any]:
        """Plain record of what was read, for the startup report and answer statistics."""
        return {
            "bundle_root": str(self.bundle_root),
            "bundle_version": self.bundle_version,
            "daily_root": str(self.daily_root) if self.daily_root else None,
            "daily_installed": self.daily_installed,
            "daily_origin": self.daily_origin,
            "state_list": ("published geometry" if self.geometry_states else "metric files (no geometry found)"),
            "ignored_files": list(self.ignored_files),
        }

    def report(self, metrics_found: int) -> str:
        """One-paragraph startup report."""
        info = self.describe()
        daily = (f"daily series: installed at {info['daily_root']} ({info['daily_origin']})" if info["daily_installed"]
                 else f"daily series: not installed (looked in {info['daily_root']}, {info['daily_origin']}; "
                      f"set {DAILY_ENV} to enable)")
        lines = [f"Published bundle: {info['bundle_root']} (schema version {info['bundle_version']}), "
                 f"{metrics_found} permitted metrics found; states from {info['state_list']}.", daily]
        if info["ignored_files"]:
            lines.append("Ignored files for states outside the published geometry: " + ", ".join(info["ignored_files"]))
        return "\n".join(lines)


def resolve_sources(bundle_root: Optional[Path] = None, daily_root: Optional[Path] = None) -> DataSources:
    """Resolve both roots once and check the bundle exists.

    Raises:
        FileNotFoundError: when the bundle root or its ``metrics`` folder is missing.
    """
    if bundle_root is None:
        from india_resilience_tool.data.optimized_bundle import resolve_optimized_bundle_root
        bundle_root = resolve_optimized_bundle_root()
    bundle_root = Path(bundle_root)
    if not (bundle_root / "metrics").is_dir():
        raise FileNotFoundError(f"No published bundle at {bundle_root} (expected a 'metrics' folder)")
    if daily_root is not None:
        daily, origin = Path(daily_root), "set by the caller"
    elif os.getenv(DAILY_ENV):
        daily, origin = Path(os.environ[DAILY_ENV]), f"from {DAILY_ENV}"
    else:
        daily, origin = bundle_root / "daily_series", "default location inside the bundle"
    version = None
    manifest = bundle_root / "bundle_manifest.json"
    if manifest.is_file():
        try:
            value = json.loads(manifest.read_text(encoding="utf-8")).get("artifact_version")
            version = value if type(value) is int else None
        except (OSError, ValueError):
            version = None
    geometry = {level: tuple(_state_names(bundle_root / "geometry" / "admin" / level, ".geojson")) for level in LEVELS}
    geometry = {level: states for level, states in geometry.items() if states}
    return DataSources(bundle_root, daily, origin, version, geometry)
