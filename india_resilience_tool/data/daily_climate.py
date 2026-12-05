"""Read-only contract for published daily area-average climate series."""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

DAILY_UNITS = {"tasmax": "°C", "tasmin": "°C", "tas": "°C", "pr": "mm/day"}
DAILY_LABELS = {"tasmax": "daily maximum temperature", "tasmin": "daily minimum temperature",
                "tas": "daily mean temperature", "pr": "daily precipitation"}
DAILY_COLUMNS = (
    "unit_key", "state", "district", "block", "model", "calendar", "year", "month", "day",
    "value", "valid_area_fraction",
)


@dataclass(frozen=True)
class DailyProduct:
    """One model-scenario or observed variable in the daily inventory."""

    source_kind: str
    source: str
    scenario: str | None
    variable: str
    level: str
    path: str
    models: list[str]
    years: list[int]
    unit_keys: list[str]
    historical_through: int | None = None


class DailyClimateReader:
    """Query a versioned daily bundle by inventory fields and canonical geography."""

    def __init__(self, root: Path, *, excluded_models: Mapping[str, Collection[str]] | None = None) -> None:
        """Load the inventory.

        Args:
            root: Daily bundle directory containing ``manifest.json``.
            excluded_models: Models to leave out, by daily variable. They are removed from
                each model product's inventory and from the rows ``read`` returns. A model
                product left with no models is dropped from the inventory.
        """
        self.root = Path(root).resolve()
        manifest = self.root / "manifest.json"
        self.metadata: dict[str, Any] = json.loads(manifest.read_text(encoding="utf-8")) if manifest.is_file() else {}
        if self.metadata and self.metadata.get("schema_version") != 1:
            raise ValueError("Unsupported daily climate bundle schema")
        self._excluded = {variable: frozenset(models) for variable, models in (excluded_models or {}).items()}
        products = []
        for entry in self.metadata.get("products", []):
            product = DailyProduct(**entry)
            dropped = self._excluded.get(product.variable, frozenset())
            if product.source_kind == "projection" and dropped & set(product.models):
                product = replace(product, models=[model for model in product.models if model not in dropped])
                if not product.models:
                    continue
            products.append(product)
        self.products = tuple(products)
        for product in self.products:
            path = Path(product.path)
            if (path.name != product.path or path.suffix != ".parquet" or product.variable not in DAILY_UNITS
                    or not product.years or not product.models or not product.unit_keys):
                raise ValueError("Invalid daily climate inventory entry")
            if product.historical_through is not None and (
                product.source_kind != "projection" or not product.scenario
                or not min(product.years) <= product.historical_through < max(product.years)
            ):
                raise ValueError("Invalid historical boundary for the daily model series")

    def read(self, product: DailyProduct, unit_key: str, start_year: int, end_year: int) -> pd.DataFrame:
        """Return a bounded slice, with missing years left for the time aggregator to account for."""
        if product not in self.products or unit_key not in product.unit_keys:
            raise ValueError("The requested series is outside the published daily climate inventory")
        if not 0 <= end_year - start_year <= 150:
            raise ValueError("Select an ordered period spanning at most 151 years")
        path = (self.root / product.path).resolve()
        if path.parent != self.root:
            raise ValueError("Daily climate partition must be within the bundle")
        frame = pq.read_table(path, columns=list(DAILY_COLUMNS), filters=[
            ("unit_key", "=", unit_key), ("year", ">=", start_year), ("year", "<=", end_year),
        ]).to_pandas()
        if product.source_kind == "projection":
            frame = frame[frame["model"].isin(product.models)].reset_index(drop=True)
        return frame
