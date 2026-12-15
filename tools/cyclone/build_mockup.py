"""Build the Cyclone Risk design mockup for all IRT districts (CHG-0998).

Computes IRIS-based cyclone wind hazard for every district (see ``tools.cyclone.iris_hazard`` for the
method), adds observed cyclone passages from IBTrACS, writes a district table and a JSON payload,
and renders a self-contained HTML mockup of how the Cyclone Risk domain would appear in IRT.

Examples::

    python -m tools.cyclone.build_mockup --dry-run
    python -m tools.cyclone.build_mockup                      # compute (~10-20 min) + render
    python -m tools.cyclone.build_mockup --from-payload       # re-render HTML from the saved payload

Reads (read-only): ``<sources>/iris/IRIS_NI_1000Y_n*.txt``, ``<sources>/ibtracs/ibtracs.NI.list.v04r01.csv``,
``<sources>/climada/tc_clim_change.py.txt``, ``IRT_DATA_DIR/districts_4326.geojson``,
``IRT_DATA_DIR/states_4326.geojson``.
Writes: ``<derived>/cyclone_district_metrics.csv``, ``<derived>/cyclone_mockup_payload.json`` and the HTML
(``--html``). Existing outputs are replaced; nothing else is touched.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd

from india_resilience_tool.config.paths import get_paths_config
from tools.cyclone import iris_hazard as ih

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = Path(__file__).with_name("templates") / "cyclone_risk_mockup.html"
DEFAULT_HTML = REPO_ROOT / "docs" / "cyclone" / "cyclone_risk_mockup.html"
N_YEARS = 10000.0
RPS = (50, 100)
VSCS_KMH = 118.0
OBS_YEARS = (1980, 2025)
OBS_RADIUS_M = 50 * 1852.0
EQUAL_AREA = 7755  # India NSF LCC, metres


def district_cells(dist: gpd.GeoDataFrame, res: float = 0.1) -> pd.DataFrame:
    """Cell centres on a ``res``-degree lattice inside each district; representative point if none."""
    minx, miny, maxx, maxy = dist.total_bounds
    xs = np.arange(np.floor(minx / res) * res + res / 2, maxx, res)
    ys = np.arange(np.floor(miny / res) * res + res / 2, maxy, res)
    gx, gy = np.meshgrid(xs, ys)
    pts = gpd.GeoDataFrame(geometry=gpd.points_from_xy(gx.ravel(), gy.ravel()), crs=4326)
    j = gpd.sjoin(pts, dist[["uid", "geometry"]], predicate="within")
    cells = pd.DataFrame({"lon": j.geometry.x.to_numpy(), "lat": j.geometry.y.to_numpy(),
                          "uid": j.uid.to_numpy()})
    extra = [(r.geometry.representative_point(), r.uid)
             for _, r in dist[~dist.uid.isin(cells.uid)].iterrows()]
    if extra:
        cells = pd.concat([cells, pd.DataFrame({"lon": [p.x for p, _ in extra], "lat": [p.y for p, _ in extra],
                                                "uid": [u for _, u in extra]})], ignore_index=True)
    return cells


def compute_state(iris: pd.DataFrame, dist: gpd.GeoDataFrame, factors: list[ih.FutureFactor]) -> pd.DataFrame:
    """District-mean hazard metrics for one state; wind in IMD km/h, chance as a 0-1 probability."""
    cells = district_cells(dist)
    w = ih.storm_max_winds(iris, cells.lon.to_numpy(), cells.lat.to_numpy())
    thr_1min = VSCS_KMH / ih.MS_TO_KMH / ih.ONE_TO_THREE_MIN
    cols = {}
    for rp in RPS:
        cols[f"hist|rp{rp}"] = ih.to_imd_kmh(ih.rp_wind(w, rp, N_YEARS))
    cols["hist|ch20"] = ih.chance_at_least_one(w, thr_1min, 20, N_YEARS)
    for f in factors:
        key = f"{f.scenario}|{f.period}|{f.pct}"
        for rp in RPS:
            cols[f"{key}|rp{rp}"] = ih.to_imd_kmh(ih.rp_wind(w, rp, N_YEARS, f.d_freq, f.d_int))
        cols[f"{key}|ch20"] = ih.chance_at_least_one(w, thr_1min, 20, N_YEARS, f.d_freq, f.d_int)
    cells = pd.concat([cells, pd.DataFrame(cols)], axis=1)
    agg = cells.drop(columns=["lon", "lat"]).groupby("uid").mean()
    agg["n_cells"] = cells.groupby("uid").size()
    agg["storms_hitting_state"] = w.shape[0]
    return agg


def load_ibtracs_imd(ibtracs_csv: Path) -> pd.DataFrame:
    """IBTrACS NI main tracks for the observed years with IMD (New Delhi) winds in knots.

    IMD winds exist only at IMD report times; they are interpolated in time within each storm
    (gaps up to 12 h, never extrapolated). Column ``imd_kt`` is NaN where IMD gives no estimate.
    """
    df = pd.read_csv(ibtracs_csv, skiprows=[1], low_memory=False,
                     usecols=["SID", "SEASON", "NAME", "ISO_TIME", "LAT", "LON", "WMO_WIND", "WMO_AGENCY", "TRACK_TYPE"])
    df = df[df.SEASON.between(*OBS_YEARS) & (df.TRACK_TYPE == "main")].copy()
    df["t"] = pd.to_datetime(df.ISO_TIME)
    df["imd_kt"] = pd.to_numeric(df.WMO_WIND, errors="coerce").where(df.WMO_AGENCY == "newdelhi")
    df = df.sort_values(["SID", "t"])
    df["imd_kt"] = df.groupby("SID", group_keys=False)[["t", "imd_kt"]].apply(
        lambda g: pd.Series(g.set_index("t")["imd_kt"].interpolate(method="time", limit=4, limit_area="inside").to_numpy(),
                            index=g.index))
    return df


def _storm_name(raw: object) -> str:
    nm = str(raw).strip()
    return nm.title() if nm and nm not in ("NOT_NAMED", "UNNAMED", "nan") else "Unnamed"


def observed_tracks(df: pd.DataFrame) -> list[dict]:
    """6-hourly track points for every storm that reached cyclonic-storm strength (>= 34 kt IMD).

    Each point is ``[lon, lat, kt]`` with ``kt`` null where IMD gives no estimate; the page colours
    each stretch by IMD class and draws stretches below 34 kt as remnants.
    """
    peak = df.groupby("SID").imd_kt.max()
    keep = df[df.SID.isin(peak[peak >= 34].index) & (df.t.dt.hour % 6 == 0) & (df.t.dt.minute == 0)]
    out = []
    for sid, g in keep.groupby("SID", sort=False):
        pts = [[round(float(x), 2), round(float(y), 2), None if pd.isna(k) else int(round(k))]
               for x, y, k in zip(g.LON, g.LAT, g.imd_kt)]
        if len(pts) >= 2:
            out.append(dict(sid=sid, name=_storm_name(g.NAME.iloc[0]), date=str(g.ISO_TIME.iloc[0])[:7],
                            peak_cls=ih.imd_class_from_kt(peak[sid]), pts=pts))
    return out


def observed_passages(ibtracs_csv: Path | pd.DataFrame, dist: gpd.GeoDataFrame) -> dict[str, list[dict]]:
    """Cyclones that were at cyclonic-storm strength (>= 34 kt, IMD 3-min) while within 50 nm of a district.

    IMD winds exist only at IMD report times, so they are interpolated in time within each storm
    (gaps up to 12 h, never extrapolated). A storm counts for a district only if at least one track
    point within 50 nm carries >= 34 kt, and it is classed by the strongest such point: its strength
    near the district, not its lifetime peak. (The IMD Hazard Atlas classes by peak, which is safe
    only because it maps coastal districts; nationally it would count weak inland remnants.)
    """
    df = ibtracs_csv if isinstance(ibtracs_csv, pd.DataFrame) else load_ibtracs_imd(ibtracs_csv)
    meta = df.groupby("SID").agg(name=("NAME", "first"), t0=("ISO_TIME", "min"))
    strong = df[df.imd_kt >= 34]
    pts = gpd.GeoDataFrame(strong, geometry=gpd.points_from_xy(strong.LON, strong.LAT), crs=4326).to_crs(EQUAL_AREA)
    d = dist.to_crs(EQUAL_AREA)
    sidx = pts.sindex
    out: dict[str, list[dict]] = {}
    for _, r in d.iterrows():
        cand = pts.iloc[sidx.query(r.geometry.buffer(OBS_RADIUS_M), predicate="intersects")]
        storms = []
        for sid, g in cand.groupby("SID"):
            near_kt = float(g.imd_kt.max())
            storms.append(dict(sid=sid, name=_storm_name(meta.at[sid, "name"]), date=str(meta.at[sid, "t0"])[:7], cls=ih.imd_class_from_kt(near_kt),
                               near_kmh=int(round(near_kt * ih.KT_TO_MS * ih.MS_TO_KMH)),
                               closest_km=int(round(float(g.distance(r.geometry).min()) / 1000))))
        storms.sort(key=lambda s: (-s["near_kmh"], s["date"]))
        out[str(r.uid)] = storms
    return out


def _simplify(geom, tol: float) -> dict:
    return json.loads(gpd.GeoSeries([geom], crs=4326).simplify(tol, preserve_topology=True).to_json())["features"][0]["geometry"]


def build_payload(sources: Path, data_dir: Path, log=print) -> tuple[dict, pd.DataFrame]:
    """Compute every district and assemble the mockup payload and the flat district table."""
    t0 = time.time()
    iris = ih.load_iris(sources / "iris")
    gmst, kn = ih.parse_climada_tables(sources / "climada" / "tc_clim_change.py.txt")
    factors = ih.knutson_factors(gmst, kn)
    dist_all = gpd.read_file(data_dir / "districts_4326.geojson")
    # LGD codes are NOT unique (new Rajasthan districts share parent codes; two J&K rows use 0): key by row
    dist_all["uid"] = [f"d{i:04d}" for i in range(len(dist_all))]
    states_all = gpd.read_file(data_dir / "states_4326.geojson")
    parts = []
    for st in sorted(dist_all.state_name.unique()):
        agg = compute_state(iris, dist_all[dist_all.state_name == st], factors)
        parts.append(agg)
        log(f"  {st:35s} districts {len(agg):3d}  storms {int(agg.storms_hitting_state.iloc[0]):5d}  "
            f"max 1-in-100 {agg['hist|rp100'].max():6.1f} km/h  [{time.time() - t0:5.0f}s]")
    metrics = pd.concat(parts)
    ib = load_ibtracs_imd(sources / "ibtracs" / "ibtracs.NI.list.v04r01.csv")
    obs = observed_passages(ib, dist_all)
    names = dist_all.set_index("uid")[["district_name", "state_name", "district_lgd_code"]]
    districts = {}
    for uid, r in metrics.iterrows():
        d = dict(name=names.at[uid, "district_name"], state=names.at[uid, "state_name"],
                 hist={m: float(r[f"hist|{m}"]) for m in ("rp100", "rp50", "ch20")}, fut={}, obs=obs.get(str(uid), []))
        for f in factors:
            for m in ("rp100", "rp50", "ch20"):
                d["fut"].setdefault(f.scenario, {}).setdefault(f.period, {}).setdefault(m, {})[f.pct] = \
                    float(r[f"{f.scenario}|{f.period}|{f.pct}|{m}"])
        districts[str(uid)] = d
    payload = dict(
        districts=districts, tracks=observed_tracks(ib),
        geo_districts={r.uid: _simplify(r.geometry, 0.01) for _, r in dist_all.iterrows()},
        geo_states={r.state_name: _simplify(r.geometry, 0.03) for _, r in states_all.iterrows()},
        meta=dict(one_to_three_min=ih.ONE_TO_THREE_MIN, vscs_kmh=VSCS_KMH, obs_years=f"{OBS_YEARS[0]}-{OBS_YEARS[1]}",
                  factors=[f.__dict__ for f in factors], built=time.strftime("%Y-%m-%d")))
    table = metrics.join(names).reset_index()
    table["observed_cyclones_1980_2025"] = table.uid.map(lambda u: len(obs.get(u, [])))
    table = table[["uid", "state_name", "district_name", "district_lgd_code"]
                  + [c for c in table.columns if c not in ("uid", "state_name", "district_name", "district_lgd_code")]]
    log(f"computed {len(districts)} districts in {time.time() - t0:.0f}s")
    return payload, table


def render_html(payload: dict, out_html: Path) -> int:
    """Inline the payload into the template and write the HTML. Returns bytes written."""
    t = TEMPLATE.read_text(encoding="utf-8")
    if t.count("__PAYLOAD__") != 1:
        raise ValueError(f"template {TEMPLATE} must contain exactly one __PAYLOAD__ marker")
    body = json.dumps(payload, separators=(",", ":"), default=lambda o: round(float(o), 4)).replace("</", "<\\/")
    out_html.parent.mkdir(parents=True, exist_ok=True)
    out_html.write_text(t.replace("__PAYLOAD__", body), encoding="utf-8")
    return out_html.stat().st_size


def main(argv: list[str] | None = None) -> int:
    cfg = get_paths_config()
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--sources", type=Path, default=cfg.data_dir / "cyclone" / "sources",
                    help="folder holding iris/, ibtracs/ and climada/ (default: IRT_DATA_DIR/cyclone/sources)")
    ap.add_argument("--derived", type=Path, default=cfg.data_dir / "cyclone" / "derived",
                    help="output folder for the district table and payload (default: IRT_DATA_DIR/cyclone/derived)")
    ap.add_argument("--html", type=Path, default=DEFAULT_HTML, help=f"output HTML (default: {DEFAULT_HTML})")
    ap.add_argument("--from-payload", action="store_true", help="skip computing; re-render from the saved payload")
    ap.add_argument("--refresh-observed", action="store_true",
                    help="recompute only the observed (IBTrACS) layer into the saved payload and table, then render")
    ap.add_argument("--dry-run", action="store_true", help="print inputs and outputs, write nothing")
    a = ap.parse_args(argv)

    payload_path = a.derived / "cyclone_mockup_payload.json"
    table_path = a.derived / "cyclone_district_metrics.csv"
    if a.refresh_observed:
        a.from_payload = True
    needed = ([payload_path] + ([table_path, a.sources / "ibtracs" / "ibtracs.NI.list.v04r01.csv",
                                 cfg.data_dir / "districts_4326.geojson"] if a.refresh_observed else [])
              if a.from_payload else
              [a.sources / "iris" / "IRIS_NI_1000Y_n0.txt", a.sources / "ibtracs" / "ibtracs.NI.list.v04r01.csv",
               a.sources / "climada" / "tc_clim_change.py.txt", cfg.data_dir / "districts_4326.geojson",
               cfg.data_dir / "states_4326.geojson"])
    missing = [p for p in needed + [TEMPLATE] if not p.is_file()]
    print("inputs:", *[f"  {'OK ' if p.is_file() else 'MISSING'} {p}" for p in needed + [TEMPLATE]], sep="\n")
    print("outputs:", *([] if a.from_payload else [f"  {table_path}", f"  {payload_path}"]), f"  {a.html}", sep="\n")
    if missing:
        print("error: missing inputs listed above", file=sys.stderr)
        return 2
    if a.dry_run:
        return 0
    if a.from_payload:
        payload = json.loads(payload_path.read_text(encoding="utf-8"))
        if a.refresh_observed:
            dist_all = gpd.read_file(cfg.data_dir / "districts_4326.geojson")
            dist_all["uid"] = [f"d{i:04d}" for i in range(len(dist_all))]
            ib = load_ibtracs_imd(a.sources / "ibtracs" / "ibtracs.NI.list.v04r01.csv")
            obs = observed_passages(ib, dist_all)
            payload["tracks"] = observed_tracks(ib)
            for uid, d in payload["districts"].items():
                d["obs"] = obs.get(uid, [])
            table = pd.read_csv(table_path)
            if "uid" not in table.columns:  # tables written before uid was kept: rows follow the payload order
                table.insert(0, "uid", list(payload["districts"].keys()))
            table["observed_cyclones_1980_2025"] = table.uid.map(lambda u: len(obs.get(u, [])))
            table.to_csv(table_path, index=False)
            payload_path.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
            print(f"refreshed observed layer for {len(obs)} districts and {len(payload['tracks'])} tracks")
    else:
        payload, table = build_payload(a.sources, cfg.data_dir)
        a.derived.mkdir(parents=True, exist_ok=True)
        table.to_csv(table_path, index=False)
        payload_path.write_text(json.dumps(payload, separators=(",", ":"), default=lambda o: round(float(o), 4)),
                                encoding="utf-8")
    size = render_html(payload, a.html)
    print(f"wrote {a.html} ({size / 1e6:.1f} MB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
