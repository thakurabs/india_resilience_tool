"""Compare the national coastal run with Climate Central (Kulp & Strauss 2019) — CHG-0813c.

Climate Central's public India figures are people (millions, LandScan 2010) living
on land below the ANNUAL flood level (GTSR one-year return level), connected to
the sea, no defences, no inland drop. Supplementary Data 1 of Kulp & Strauss
(2019), Nat. Commun. 10:4844, doi:10.1038/s41467-019-12808-z.

Our run is compared at the same statistic (COAST-RP one-year level), with and
without our 0.2 m/km inland drop, today and in 2050 (SSP2-4.5 ~ RCP4.5,
SSP5-8.5 ~ RCP8.5). People are WorldPop 2025, so the share of national
population is the fairer comparison (LandScan 2010 India = 1.2 bn; WorldPop 2025
= 1.457 bn). The Rann of Kutch is reported separately in our run; it is added
back here because Kulp & Strauss do not separate it.

Usage (repo root, irt env):
    python docs/coastal/evidence/climate_central_comparison_20261107/compare.py \
        scratch/coastal/national_india_20261107_v2/districts.csv
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
INDIA_POP_WORLDPOP_2025 = 1_457_435_776  # irt_data/population/population_national_summary.csv

# (our run, Kulp & Strauss SeaLevel row)
PAIRS = [
    ("Today", "yearly_high_water__rp1", "annual_nodrop_baseline__comparison", "Present day"),
    ("2050, SSP2-4.5 / RCP4.5", "annual_ssp245_2050__comparison", "annual_nodrop_ssp245_2050__comparison", "K14_rcp45_2050"),
    ("2050, SSP5-8.5 / RCP8.5", "annual_ssp585_2050__comparison", "annual_nodrop_ssp585_2050__comparison", "K14_rcp85_2050"),
]


def ours(d: pd.DataFrame, run: str) -> dict[str, float]:
    """People and area for one run, nationally, with the Rann added back."""
    sep_p = [c for c in d.columns if c.startswith("separate_flooded_people__") and c.endswith(f"__{run}")]
    sep_a = [c for c in d.columns if c.startswith("separate_flooded_km2__") and c.endswith(f"__{run}")]
    people = d[f"flooded_people__{run}"].sum() + d[sep_p].to_numpy().sum()
    area = d[f"flooded_km2__{run}"].sum() + d[sep_a].to_numpy().sum()
    return {"people_m": people / 1e6, "pct": 100 * people / INDIA_POP_WORLDPOP_2025, "area_km2": area,
            "rann_km2": d[sep_a].to_numpy().sum()}


def cc(table: str, row: str, col: str) -> str:
    """Kulp & Strauss value for India (p50 with p5-p95 where given)."""
    k = pd.read_csv(HERE / table)
    k = k[(k.Place.str.strip('"') == "India") & (k.SeaLevel == row)].iloc[0]
    p50 = str(k[f"{col}_p50"]).strip()
    lo, hi = str(k[f"{col}_p5"]).strip(), str(k[f"{col}_p95"]).strip()
    return p50 if lo == "--" else f"{p50} ({lo}-{hi})"


def main(districts: Path) -> None:
    """Print and save the comparison table."""
    d = pd.read_csv(districts)
    rows = []
    for label, drop_run, nodrop_run, ks in PAIRS:
        a, b = ours(d, drop_run), ours(d, nodrop_run)
        rows.append({
            "scenario": label,
            "ours_with_drop_people_m": round(a["people_m"], 2), "ours_with_drop_pct": round(a["pct"], 2),
            "ours_no_drop_people_m": round(b["people_m"], 2), "ours_no_drop_pct": round(b["pct"], 2),
            "ours_with_drop_km2": round(a["area_km2"]), "ours_no_drop_km2": round(b["area_km2"]),
            "rann_in_no_drop_km2": round(b["rann_km2"]),
            "cc_coastaldem_people_m": cc("kulp_strauss_2019_sd1_people_millions.csv", ks, "CoastalDEM_RL1"),
            "cc_coastaldem_pct": cc("kulp_strauss_2019_sd_percent_of_population.csv", ks, "CoastalDEM_RL1"),
            "cc_srtm_people_m": cc("kulp_strauss_2019_sd1_people_millions.csv", ks, "SRTM_RL1"),
            "cc_meritdem_people_m": cc("kulp_strauss_2019_sd1_people_millions.csv", ks, "MERITDEM_RL1"),
        })
    out = pd.DataFrame(rows)
    out.to_csv(HERE / "comparison.csv", index=False)
    print(out.T.to_string())


if __name__ == "__main__":
    main(Path(sys.argv[1]))
