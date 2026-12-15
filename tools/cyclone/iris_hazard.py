"""IRIS-based cyclone wind hazard for IRT districts, with Knutson et al. (2020) future scaling.

Diagnostic / design-support code (CHG-0998). Not runtime: nothing in ``india_resilience_tool/``
imports this module.

Method summary
--------------
* **Storms**: IRIS synthetic event set (Sparks & Toumi 2024), North Indian Ocean, 10,000 years,
  Category 1+ storms only (64 kt 1-min at lifetime maximum intensity). Wind = 1-min sustained, m/s, 10 m.
* **Wind field**: IRIS radial profile, symmetric (no translation asymmetry, no surface roughness):
  ``V = Vmax * r / RMW`` for ``r <= RMW``; ``V = Vmax * (RMW / r) ** alpha`` beyond, with
  ``alpha = ln(Vmax / 18) / ln(R18 / RMW)`` so that ``V(R18) = 18 m/s``. Tracks are interpolated
  linearly from 3-hourly to 30-min steps.
* **Hazard per cell**: each storm's maximum wind at the cell; winds below 18 m/s are set to 0.
  Return-period wind at T years = the wind exceeded by ``n_years / T`` storms.
* **District value** = mean over 0.1-degree cell centres inside the district (a typical location);
  a district with no cell centre uses its representative point.
* **IMD units**: 3-min = 1-min / 1.05 (Harper et al. 2008 draft WMO conversion table, "off-sea"
  onshore exposure; provisional until checked against WMO/TD-No. 1555). Shown in km/h.
* **Future**: Knutson et al. (2020) North Indian Ocean percent changes at 2 C, converted to a
  scenario/period change with CLIMADA's log-linear GMST scaling (Jewson 2021) against the
  1990-2010 baseline. Winds are multiplied by ``1 + dI`` and storm rates by ``1 + dF``
  (all-category frequency); the Category 4-5 frequency factor is NOT applied on top (it would
  double count the intensity change). RCP4.5 / RCP8.5 stand in for SSP2-4.5 / SSP5-8.5.
* **Missing data**: none is imputed. A cell no storm reaches has wind 0 at every return period
  ("below cyclone strength"), which is a hazard statement, not missing data.
"""
from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

R_EARTH_KM = 6371.0
KT_TO_MS = 0.514444
MS_TO_KMH = 3.6
ONE_TO_THREE_MIN = 1.0 / 1.05
GALE_MS = 18.0
NI_BASIN_INDEX = 3  # CLIMADA Knutson table basin order: NA, WP, EP, NI, SI, SP
KNUTSON_VARS = {"freq_all": 0, "freq_cat45": 1, "intensity": 2, "rain_rate": 3}
KNUTSON_PCTS = {"p05_10": 0, "p25": 1, "p50": 2, "p75": 3, "p90_95": 4}
RCP_COLUMNS = {"RCP2.6": 0, "RCP4.5": 1, "RCP6.0": 2, "RCP8.5": 3}
GMST_START_YEAR = 1880

# IMD classification (3-min sustained), lower bounds in km/h and knots
IMD_CLASSES_KMH = [("SuCS", 222.0), ("ESCS", 167.0), ("VSCS", 118.0), ("SCS", 89.0), ("CS", 62.0)]
IMD_CLASSES_KT = [("SuCS", 120.0), ("ESCS", 90.0), ("VSCS", 64.0), ("SCS", 48.0), ("CS", 34.0)]

IRIS_COLUMNS = ["tcid", "basin", "year", "tc", "month", "ts", "lon", "lat", "vmax", "pmin", "rmw", "r18"]


# ----------------------------------------------------------------------------------- units
def to_imd_kmh(v_1min_ms: np.ndarray | float) -> np.ndarray | float:
    """Convert 1-min sustained wind (m/s) to the IMD 3-min convention in km/h."""
    return v_1min_ms * ONE_TO_THREE_MIN * MS_TO_KMH


def imd_class_from_kmh(kmh: float) -> str | None:
    """IMD class name for a 3-min wind in km/h, or None below cyclonic-storm strength (62 km/h)."""
    for name, lo in IMD_CLASSES_KMH:
        if kmh >= lo:
            return name
    return None


def imd_class_from_kt(kt: float) -> str | None:
    """IMD class name for a 3-min wind in knots, or None below 34 kt."""
    for name, lo in IMD_CLASSES_KT:
        if kt >= lo:
            return name
    return None


# ----------------------------------------------------------------------------------- inputs
def load_iris(iris_dir: Path, basin: str = "NI") -> pd.DataFrame:
    """Read the ten 1,000-year IRIS files for one basin, sorted by storm and time step.

    Raises:
        FileNotFoundError: if any of the ten files is missing.
    """
    paths = [iris_dir / f"IRIS_{basin}_1000Y_n{i}.txt" for i in range(10)]
    missing = [p for p in paths if not p.is_file()]
    if missing:
        raise FileNotFoundError(f"IRIS files missing: {', '.join(str(p) for p in missing)}")
    df = pd.concat((pd.read_csv(p, sep=r"\s+", comment="#", header=None, names=IRIS_COLUMNS) for p in paths),
                   ignore_index=True)
    df["lon"] = np.where(df.lon > 180, df.lon - 360, df.lon)
    return df.sort_values(["tcid", "ts"]).reset_index(drop=True)


def parse_climada_tables(path: Path) -> tuple[np.ndarray, np.ndarray]:
    """Return (gmst[4, 221], knutson[4, 6, 5]) parsed as literals from CLIMADA's tc_clim_change.py.

    The file is parsed with ``ast`` and never executed.

    Raises:
        ValueError: if either table cannot be found or has an unexpected shape.
    """
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found: dict[str, np.ndarray] = {}
    for fn in (n for n in tree.body if isinstance(n, ast.FunctionDef)):
        if fn.name not in ("get_gmst_info", "get_knutson_data"):
            continue
        for node in ast.walk(fn):
            if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "array" and node.args:
                try:
                    found[fn.name] = np.array(ast.literal_eval(node.args[0]), dtype=float)
                    break
                except ValueError:
                    continue
    gmst, kn = found.get("get_gmst_info"), found.get("get_knutson_data")
    if gmst is None or kn is None or gmst.shape != (4, 221) or kn.shape != (4, 6, 5):
        raise ValueError(f"unexpected CLIMADA tables in {path}: "
                         f"gmst={None if gmst is None else gmst.shape}, knutson={None if kn is None else kn.shape}")
    return gmst, kn


# ----------------------------------------------------------------------------------- Knutson
def knutson_change(gmst: np.ndarray, k_pct_at_2c: float, baseline: tuple[int, int],
                   window: tuple[int, int]) -> np.ndarray:
    """Percent change per RCP between the mean of ``window`` and ``baseline`` (inclusive years).

    CLIMADA/Jewson (2021) log-linear form: ``property ~ exp(beta * GMST)`` with
    ``beta = 0.5 * ln(1 + K / 100)``, so a 2 C GMST rise gives exactly ``K`` percent.
    """
    beta = 0.5 * np.log(0.01 * k_pct_at_2c + 1.0)
    props = np.exp(beta * gmst)
    b = props[:, baseline[0] - GMST_START_YEAR: baseline[1] - GMST_START_YEAR + 1].mean(axis=1)
    f = props[:, window[0] - GMST_START_YEAR: window[1] - GMST_START_YEAR + 1].mean(axis=1)
    return (f - b) / b * 100.0


@dataclass(frozen=True)
class FutureFactor:
    """Fractional changes applied to the historical hazard for one scenario/period/percentile."""
    scenario: str
    period: str
    pct: str
    d_freq: float
    d_int: float


def knutson_factors(gmst: np.ndarray, knutson: np.ndarray,
                    scenarios: dict[str, str] | None = None,
                    periods: tuple[tuple[int, int], ...] = ((2020, 2040), (2040, 2060), (2060, 2080)),
                    pcts: tuple[str, ...] = ("p25", "p50", "p75"),
                    baseline: tuple[int, int] = (1990, 2010)) -> list[FutureFactor]:
    """North Indian Ocean frequency and intensity factors for IRT scenarios and periods.

    ``scenarios`` maps an IRT scenario key to a CLIMADA RCP column name.
    """
    scenarios = scenarios or {"ssp245": "RCP4.5", "ssp585": "RCP8.5"}
    out = []
    for sc, rcp in scenarios.items():
        col = RCP_COLUMNS[rcp]
        for per in periods:
            for pct in pcts:
                pi = KNUTSON_PCTS[pct]
                dF = knutson_change(gmst, knutson[KNUTSON_VARS["freq_all"], NI_BASIN_INDEX, pi], baseline, per)[col]
                dI = knutson_change(gmst, knutson[KNUTSON_VARS["intensity"], NI_BASIN_INDEX, pi], baseline, per)[col]
                out.append(FutureFactor(sc, f"{per[0]}-{per[1]}", pct, dF / 100.0, dI / 100.0))
    return out


# ----------------------------------------------------------------------------------- wind field
def wind_profile(r_km: np.ndarray, vmax: np.ndarray, rmw: np.ndarray, r18: np.ndarray) -> np.ndarray:
    """IRIS radial wind profile (m/s); broadcasts over its inputs. Invalid shapes give 0."""
    rmw = np.maximum(rmw, 1.0)
    with np.errstate(divide="ignore", invalid="ignore"):
        alpha = np.where((vmax > GALE_MS) & (r18 > rmw), np.log(vmax / GALE_MS) / np.log(r18 / rmw), np.nan)
        v = np.where(r_km <= rmw, vmax * r_km / rmw, vmax * (rmw / np.maximum(r_km, 1e-6)) ** alpha)
    return np.nan_to_num(v, nan=0.0)


def _haversine_km(lat1: np.ndarray, lon1: np.ndarray, lat2: np.ndarray, lon2: np.ndarray) -> np.ndarray:
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = (np.sin((lat1 - lat2) / 2) ** 2
         + np.cos(lat1) * np.cos(lat2) * np.sin((lon1 - lon2) / 2) ** 2)
    return 2 * R_EARTH_KM * np.arcsin(np.sqrt(np.clip(a, 0.0, 1.0)))


def storm_max_winds(iris: pd.DataFrame, cell_lon: np.ndarray, cell_lat: np.ndarray,
                    substeps: int = 6, margin_km: float = 50.0) -> np.ndarray:
    """Per-storm maximum 1-min wind (m/s) at each cell; rows = storms reaching >= 18 m/s somewhere.

    Each storm is compared only with cells inside its track bounding box widened by its largest
    gale radius plus ``margin_km``. Returns an array of shape (n_storms_hit, n_cells), float32.
    """
    cell_lon = np.asarray(cell_lon, float)
    cell_lat = np.asarray(cell_lat, float)
    pad = 6.0
    box = iris[iris.lon.between(cell_lon.min() - pad, cell_lon.max() + pad)
               & iris.lat.between(cell_lat.min() - pad, cell_lat.max() + pad)]
    rows = []
    for _, g in box.groupby("tcid", sort=False):
        n = len(g)
        tt = np.arange(0, n - 1 + 1e-9, 1.0 / substeps) if n > 1 else np.array([0.0])
        idx = np.arange(n)
        lon = np.interp(tt, idx, g.lon.to_numpy()); lat = np.interp(tt, idx, g.lat.to_numpy())
        vm = np.interp(tt, idx, g.vmax.to_numpy()); rm = np.interp(tt, idx, g.rmw.to_numpy())
        r18 = np.interp(tt, idx, g.r18.to_numpy())
        reach_deg = (r18.max() + margin_km) / 111.0
        sel = np.flatnonzero((cell_lat >= lat.min() - reach_deg) & (cell_lat <= lat.max() + reach_deg)
                             & (cell_lon >= lon.min() - reach_deg / np.cos(np.radians(23)))
                             & (cell_lon <= lon.max() + reach_deg / np.cos(np.radians(23))))
        if sel.size == 0:
            continue
        r = _haversine_km(lat[:, None], lon[:, None], cell_lat[sel][None, :], cell_lon[sel][None, :])
        v = wind_profile(r, vm[:, None], rm[:, None], r18[:, None]).max(axis=0)
        v[v < GALE_MS] = 0.0
        if v.max() <= 0:
            continue
        row = np.zeros(cell_lon.size, dtype="float32")
        row[sel] = v
        rows.append(row)
    return np.vstack(rows) if rows else np.zeros((0, cell_lon.size), dtype="float32")


# ----------------------------------------------------------------------------------- hazard stats
def rp_wind(w: np.ndarray, rp_years: float, n_years: float, d_freq: float = 0.0, d_int: float = 0.0) -> np.ndarray:
    """Per-cell wind at return period ``rp_years`` (same units as ``w``).

    The wind exceeded by ``n_years / rp / (1 + d_freq)`` storms, linearly interpolated between ranks,
    then multiplied by ``1 + d_int``. Cells with fewer exceeding storms than needed return 0.
    """
    k = n_years / rp_years / (1.0 + d_freq)
    n_cells = w.shape[1]
    if w.shape[0] == 0:
        return np.zeros(n_cells)
    s = -np.sort(-w, axis=0)
    def at(i: int) -> np.ndarray:
        return s[i - 1] if 1 <= i <= s.shape[0] else np.zeros(n_cells)
    k0 = int(np.floor(k)); frac = k - k0
    val = at(k0) * (1 - frac) + at(k0 + 1) * frac if k0 >= 1 else at(1)
    return val * (1.0 + d_int)


def chance_at_least_one(w: np.ndarray, threshold: float, horizon_years: float, n_years: float,
                        d_freq: float = 0.0, d_int: float = 0.0) -> np.ndarray:
    """Per-cell Poisson probability of at least one storm with wind >= ``threshold`` in the horizon."""
    if w.shape[0] == 0:
        return np.zeros(w.shape[1])
    rate = (w >= threshold / (1.0 + d_int)).sum(axis=0) / n_years * (1.0 + d_freq)
    return 1.0 - np.exp(-rate * horizon_years)
