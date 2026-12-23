"""Normalize a local NASA/IPCC AR6 regional total-RSL NetCDF to the pilot table.

No download, spatial interpolation, datum conversion or temporal extrapolation.
Operators select an exact regional location ID and declare the documented
1995–2014 baseline. Keep the original file and the generated provenance sidecar.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

from tools.coastal.pipeline import digest, save_json


def normalize(
    source: Path,
    output: Path,
    scenario: str,
    location_id: int,
    citation: str,
    baseline: str,
) -> Path:
    """Extract every supplied year/quantile for one exact AR6 regional location."""
    if scenario not in ("ssp245", "ssp585") or baseline != "1995-2014":
        raise ValueError("Require ssp245/ssp585 and documented 1995-2014 baseline")
    if not citation.strip():
        raise ValueError(
            "Original AR6 total relative sea-level source citation required"
        )
    if output.exists():
        raise FileExistsError(output)
    with xr.open_dataset(source) as ds:
        required = {"sea_level_change", "locations", "years", "quantiles", "lon", "lat"}
        if not required.issubset(ds.variables):
            raise ValueError(f"AR6 regional NetCDF requires {sorted(required)}")
        if ds.sea_level_change.attrs.get("units") not in (
            "mm",
            "millimeters",
            "millimetres",
        ):
            raise ValueError("Expected AR6 relative sea-level-change units mm")
        if set(ds.sea_level_change.dims) != {"quantiles", "years", "locations"}:
            raise ValueError("Unexpected AR6 projection dimensions")
        if int((ds.locations == location_id).sum()) != 1:
            raise ValueError(
                "Regional location ID absent or duplicated; global mean is not a regional substitute"
            )
        d = ds.sel(locations=location_id)
        lon, lat = float(d.lon), float(d.lat)
        if not -180 <= lon <= 180 or not -90 <= lat <= 90:
            raise ValueError("Not a valid regional AR6 location")
        rows = []
        for year in d.years.values:
            for quantile in d["quantiles"].values:
                value = float(d.sea_level_change.sel(years=year, quantiles=quantile))
                if not np.isfinite(value):
                    raise ValueError("Missing AR6 projection; no filling allowed")
                rows.append(
                    dict(
                        scenario=scenario,
                        year=int(year),
                        quantile=float(quantile),
                        relative_sea_level_mm=value,
                        location_id=str(location_id),
                        longitude=lon,
                        latitude=lat,
                    )
                )
    output.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_csv(output, index=False)
    save_json(
        output.with_suffix(".provenance.json"),
        {
            "source": str(source.resolve()),
            "source_sha256": digest(source),
            "citation": citation,
            "baseline": baseline,
            "scenario": scenario,
            "location_id": location_id,
            "output_sha256": digest(output),
            "processing": "exact regional ID extraction; total relative sea-level change; no interpolation",
        },
    )
    return output


def main() -> None:
    """Expose a local-file-only AR6 normalization command."""
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", required=True, type=Path)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--scenario", required=True, choices=["ssp245", "ssp585"])
    p.add_argument("--location-id", required=True, type=int)
    p.add_argument("--citation", required=True)
    p.add_argument("--baseline", required=True, choices=["1995-2014"])
    args = p.parse_args()
    print(
        normalize(
            args.source,
            args.output,
            args.scenario,
            args.location_id,
            args.citation,
            args.baseline,
        )
    )


if __name__ == "__main__":
    main()
