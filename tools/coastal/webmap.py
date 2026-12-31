"""Interactive Leaflet map of a national static coastal run (CHG-0813e).

Writes ``<work_dir>/webmap/``:

    index.html                       Leaflet page (Leaflet + Esri / OpenStreetMap base
                                     maps loaded from the web; nothing else needed)
    overlays/<run>/<tile>.png        flooded land (depth >= threshold) in red,
                                     transparent elsewhere, resampled to Web Mercator
                                     rows so it lines up with the base map
    runs.js                          run catalogue: tiles with flooding, bounds, areas

Runs offered (when present in the work dir):

* lower estimate (COAST-RP 100-year + AR6 median SLR) and upper estimate (lower +
  INCOIS gap), both with the run's inland drop (0 since CHG-0819: Climate Central's
  method, so the lower estimate *is* Climate Central's setting);
* for older runs with a drop, the ``rp100_nodrop_*`` comparison runs as a separate
  "Climate Central settings" method;
* yearly high water (COAST-RP 1-year, no SLR) as an optional layer.

Each output pixel (about ``--pixel-m`` metres) is flooded when at least half of
the 30 m land cells inside it are. Opens from disk (``file://``) with Esri base maps;
OpenStreetMap's own tiles need the folder served over http (``python -m http.server``),
because OSM blocks requests without a page address (CARTO now requires an API key).

Usage:
    python -m tools.coastal.webmap --spec examples/coastal/national_india.yml [--pixel-m 90] [--dry-run] [--html-only]
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np

from tools.coastal import national_run

FLOOD_RGB = (240, 84, 84)


def run_catalogue(spec: dict) -> list[dict]:
    """Runs to offer in the map, in display order, that exist in the work dir."""
    work = spec["work_dir"] / "depth"
    out = []

    def add(key: str, method: str, scenario: str, year: str, label: str) -> None:
        if (work / key).is_dir():
            out.append(dict(key=key, method=method, scenario=scenario, year=year, label=label))

    add("rp100_nodrop_baseline__comparison", "cc", "today", "today", "Climate Central settings, today")
    for ssp in spec.get("ssps", []):
        add(f"rp100_nodrop_{ssp}_2050__comparison", "cc", ssp, "2050", f"Climate Central settings, {ssp} 2050")
    for bound in ("lower", "upper"):
        add(f"baseline__{bound}", bound, "today", "today", f"{bound.capitalize()} estimate, today")
        for ssp in spec.get("ssps", []):
            for period, year in national_run.PERIOD_YEAR.items():
                if period in spec.get("periods", []):
                    add(f"{ssp}_{year}__{bound}", bound, ssp, str(year), f"{bound.capitalize()} estimate, {ssp} {year}")
    add("yearly_high_water__rp1", "yhw", "today", "today", "Yearly high water (today)")
    return out


def mercator_rows(north: float, south: float, height: int) -> np.ndarray:
    """Source-row index (in a lat/lon grid from north to south) for each output row equally spaced in Mercator y."""
    def merc(lat):
        return np.log(np.tan(np.pi / 4 + np.radians(lat) / 2))

    y = np.linspace(merc(north), merc(south), height, endpoint=False) + (merc(south) - merc(north)) / height / 2
    lat = np.degrees(2 * np.arctan(np.exp(y)) - np.pi / 2)
    return np.clip(((north - lat) / (north - south) * height).astype(int), 0, height - 1)


def tile_png(src: Path, dst: Path, factor: int, threshold: float) -> tuple[list[float], int] | None:
    """Write one overlay PNG; return ([south, west, north, east], flooded pixels) or None if dry."""
    import rasterio
    from PIL import Image

    with rasterio.open(src) as r:
        d = r.read(1, masked=True).astype(float).filled(np.nan)
        b = r.bounds
    h, w = -(-d.shape[0] // factor) * factor, -(-d.shape[1] // factor) * factor
    pad = np.full((h, w), np.nan)
    pad[: d.shape[0], : d.shape[1]] = d
    blk = pad.reshape(h // factor, factor, w // factor, factor)
    wet = (np.nan_to_num(blk) >= threshold).sum(axis=(1, 3))
    land = np.isfinite(blk).sum(axis=(1, 3))
    flood = (wet > 0) & (wet * 2 >= land)
    if not flood.any():
        return None
    north = b.top
    south = b.top - h * (b.top - b.bottom) / d.shape[0]
    flood = flood[mercator_rows(north, south, flood.shape[0])]
    img = Image.fromarray(flood.astype(np.uint8), mode="P")
    img.putpalette([0, 0, 0, *FLOOD_RGB] + [0] * (256 - 2) * 3)
    dst.parent.mkdir(parents=True, exist_ok=True)
    img.save(dst, optimize=True, transparency=0)
    east = b.left + w * (b.right - b.left) / d.shape[1]
    return [south, b.left, north, east], int(flood.sum())


def national_areas(spec: dict, runs: list[dict]) -> dict[str, dict]:
    """India totals (km2) per run from districts.csv: main area and separately reported area."""
    import pandas as pd

    d = pd.read_csv(spec["work_dir"] / "districts.csv")
    out = {}
    for r in runs:
        main = d.get(f"flooded_km2__{r['key']}")
        sep = [c for c in d.columns if c.startswith("separate_flooded_km2__") and c.endswith(f"__{r['key']}")]
        out[r["key"]] = {"km2": round(float(main.sum())) if main is not None else None,
                         "separate_km2": round(float(d[sep].to_numpy().sum())) if sep else 0}
    return out


def write_html(path: Path, rann_geojson: str | None) -> None:
    """Write the Leaflet page (data come from runs.js next to it)."""
    path.write_text(HTML.replace("__RANN__", rann_geojson or "null"), encoding="utf-8")


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--spec", type=Path, required=True)
    parser.add_argument("--pixel-m", type=float, default=90.0, help="Overlay pixel size, metres (multiple of 30)")
    parser.add_argument("--dry-run", action="store_true", help="List runs and tiles; write nothing")
    parser.add_argument("--html-only", action="store_true",
                        help="Rewrite index.html only (overlays and runs.js already built)")
    args = parser.parse_args()
    spec = national_run.read_spec(args.spec)
    work = spec["work_dir"]
    factor = max(1, int(round(args.pixel_m / 30.0)))
    runs = run_catalogue(spec)
    out = work / "webmap"
    print(f"{len(runs)} runs x {len(spec['tiles'])} tiles, ~{factor * 30} m pixels -> {out}")
    if args.dry_run:
        for r in runs:
            print(" ", r["key"], "|", r["label"])
        return
    if args.html_only:
        if not (out / "runs.js").is_file():
            raise FileNotFoundError(f"{out / 'runs.js'} missing: build the overlays first (run without --html-only)")
        write_html(out / "index.html", rann_json(spec))
        print(out / "index.html")
        return
    areas = national_areas(spec, runs)
    catalogue = []
    for r in runs:
        tiles = {}
        for tile in spec["tiles"]:
            src = work / "depth" / r["key"] / f"{tile}.tif"
            if not src.is_file():
                continue
            res = tile_png(src, out / "overlays" / r["key"] / f"{tile}.png", factor, spec["depth_threshold_m"])
            if res:
                tiles[tile] = res[0]
        catalogue.append({**r, **areas[r["key"]], "tiles": tiles})
        print(f"{r['key']}: {len(tiles)} tiles with flooding", flush=True)
    meta = {"pixel_m": factor * 30, "threshold_m": spec["depth_threshold_m"],
            "rate_m_per_km": spec["rate_m_per_km"], "change_id": "CHG-0819"}
    (out / "runs.js").write_text("window.RUNS = " + json.dumps(catalogue) + ";\nwindow.META = "
                                 + json.dumps(meta) + ";\n", encoding="utf-8")
    write_html(out / "index.html", rann_json(spec))
    print(out / "index.html")


def rann_json(spec: dict) -> str | None:
    """GeoJSON of the separately reported areas (e.g. Rann of Kutch), simplified for display."""
    if not spec.get("separate_areas"):
        return None
    import geopandas as gpd

    g = gpd.GeoDataFrame(pd_concat([gpd.read_file(p) for p in spec["separate_areas"].values()]), crs="EPSG:4326")
    return g[["geometry"]].simplify(0.002).to_json()


def pd_concat(frames):
    """Concatenate GeoDataFrames (keeps geopandas import local)."""
    import pandas as pd

    return pd.concat(frames, ignore_index=True)


HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>India coastal flood screening map (IRT)</title>
<link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">
<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script src="runs.js"></script>
<style>
  html, body, #map { height: 100%; margin: 0; font-family: system-ui, -apple-system, "Segoe UI", sans-serif; }
  #panel { position: absolute; top: 12px; left: 12px; z-index: 1000; width: 300px; background: #fff;
           border-radius: 8px; box-shadow: 0 2px 10px rgba(0,0,0,.25); padding: 14px 16px; font-size: 13px; }
  #panel h1 { font-size: 15px; margin: 0 0 4px; color: #0b3570; }
  #panel .sub { color: #555; margin-bottom: 10px; line-height: 1.35; }
  .group { margin: 10px 0; }
  .group > .lab { font-size: 11px; font-weight: 600; letter-spacing: .04em; color: #0b3570; text-transform: uppercase; margin-bottom: 4px; }
  .opt { display: block; margin: 3px 0; cursor: pointer; }
  .opt input { margin-right: 6px; }
  .opt.disabled { color: #aaa; cursor: default; }
  .seg { display: flex; gap: 4px; flex-wrap: wrap; }
  .seg button { flex: 1; border: 1px solid #b9c7dd; background: #f4f7fb; border-radius: 4px; padding: 4px 6px;
                cursor: pointer; font-size: 12px; }
  .seg button.on { background: #0b3570; color: #fff; border-color: #0b3570; }
  .seg button:disabled { opacity: .35; cursor: default; }
  #stat { background: #fdf0f0; border-left: 4px solid #f05454; padding: 6px 8px; margin-top: 8px; line-height: 1.4; }
  #explain { color: #444; font-size: 12px; line-height: 1.4; margin-top: 8px; }
  #cc { display: block; text-align: center; margin-top: 10px; padding: 7px; background: #0b3570; color: #fff;
        border-radius: 5px; text-decoration: none; font-weight: 600; }
  #cc.off { background: #9aa8bd; pointer-events: none; }
  #legend { position: absolute; bottom: 24px; right: 12px; z-index: 1000; background: #fff; padding: 8px 10px;
            border-radius: 6px; box-shadow: 0 1px 6px rgba(0,0,0,.25); font-size: 12px; }
  .sw { display: inline-block; width: 14px; height: 14px; vertical-align: -2px; margin-right: 6px; border-radius: 2px; }
  #foot { position: absolute; bottom: 4px; left: 12px; z-index: 1000; font-size: 10.5px; color: #333;
          background: rgba(255,255,255,.85); padding: 3px 6px; border-radius: 4px; max-width: 60%; }
  input[type=range] { width: 100%; }
</style>
</head>
<body>
<div id="map"></div>
<div id="panel">
  <h1>Coastal flooding, 100-year level</h1>
  <div class="sub">IRT screening map, using Climate Central's published method (connected areas below the flood level).</div>

  <div class="group"><div class="lab">Estimate</div><div id="methods"></div></div>

  <div class="group"><div class="lab">Emissions scenario</div>
    <div class="seg" id="scen"></div></div>
  <div class="group"><div class="lab">Year</div>
    <div class="seg" id="year"></div></div>

  <div class="group"><div class="lab">Extra layers</div>
    <label class="opt"><input type="checkbox" id="yhw">Already wet at a yearly high water</label>
    <label class="opt"><input type="checkbox" id="rann" checked>Rann of Kutch (reported separately)</label>
  </div>
  <div class="group"><div class="lab">Opacity</div><input type="range" id="op" min="0.2" max="1" step="0.05" value="0.85"></div>

  <div id="stat"></div>
  <div id="explain"></div>
  <a id="cc" target="_blank" rel="noopener">Open this view in Climate Central &#8599;</a>
</div>
<div id="legend"><span class="sw" style="background:#f05454"></span><span id="leglab">Below 100-year flood level</span>
  <div id="legyhw" style="display:none;margin-top:4px"><span class="sw" style="background:#0b3570"></span>Wet at a yearly high water</div></div>
<div id="foot">Screening estimate: DeltaDTM terrain, COAST-RP flood levels, IPCC AR6 median sea-level rise; no flood defences,
  not checked against observed floods. Flooded = depth &ge; 0.1 m. Map pixels &asymp; <span id="px"></span> m.</div>
<script>
const SCEN = [["today","Today"],["ssp245","SSP2-4.5"],["ssp585","SSP5-8.5"]];
const YEARS = [["today","Today"],["2030","2030"],["2050","2050"],["2070","2070"]];
const NODROP = META.rate_m_per_km === 0;
const CC_TEXT = "Same method and inputs as Climate Central's Coastal Risk Screening Tool set to <b>sea level rise + " +
  "100-year flood</b>, medium luck, IPCC 2021, areas isolated by higher land excluded: COAST-RP 100-year level + AR6 " +
  "median rise, flooding all connected land below that level. Remaining differences from their map come from the " +
  "terrain (their CoastalDEM, our DeltaDTM).";
const METHODS = {
  cc: {label: "Climate Central settings (no inland drop)", text: CC_TEXT},
  lower: {label: NODROP ? "Lower estimate (Climate Central's setting)" : `Ours: lower estimate (${META.rate_m_per_km} m/km drop)`,
          text: NODROP ? CC_TEXT + " A model minimum without waves: measured levels have already exceeded it at " +
                         "Visakhapatnam and Kochi."
                       : `The same 100-year level, but the water surface falls ${META.rate_m_per_km} m per km inland ` +
                         "(calibrated to a hydrodynamic model at Paradip; retired method)."},
  upper: {label: NODROP ? "Upper estimate (+ INCOIS gap)" : `Ours: upper estimate (+ INCOIS gap, ${META.rate_m_per_km} m/km drop)`,
          text: "Lower estimate plus the INCOIS (2025) gap (wave set-up and a cautious tide + surge sum), same " +
                "method. Closer to measured extremes; likely inflated in Saurashtra, Kutch, north Kerala and coastal Karnataka."},
};
const RUN = Object.fromEntries(RUNS.map(r => [r.key, r]));
document.getElementById("px").textContent = META.pixel_m;

const map = L.map("map", {zoomControl: false, preferCanvas: true}).setView([20.5, 80.5], 5);
L.control.zoom({position: "topright"}).addTo(map);
// Base maps checked 2026-11-10 from a page opened from disk (file://): Esri's public
// tiles load; OpenStreetMap's volunteer servers block requests without a page address
// ("Access blocked") and work only when this folder is served over http; CARTO now
// returns "API KEY REQUIRED" tiles either way, so it is not offered.
const esri = (svc, attr) => L.tileLayer(`https://server.arcgisonline.com/ArcGIS/rest/services/${svc}/MapServer/tile/{z}/{y}/{x}`,
      {maxZoom: 19, attribution: attr});
const bases = {
  "Streets (Esri)": esri("World_Street_Map", "Tiles &copy; Esri &mdash; Esri, HERE, Garmin, OpenStreetMap contributors"),
  "Light grey (Esri)": esri("Canvas/World_Light_Gray_Base", "Tiles &copy; Esri &mdash; Esri, HERE, Garmin"),
  "OpenStreetMap (only when served over http)": L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png",
      {maxZoom: 19, attribution: "&copy; OpenStreetMap contributors"}),
};
bases[location.protocol === "file:" ? "Streets (Esri)" : "OpenStreetMap (only when served over http)"].addTo(map);
L.control.layers(bases, null, {position: "topright"}).addTo(map);
L.control.scale({position: "bottomright", imperial: false}).addTo(map);

const present = [...new Set(RUNS.map(r => r.method))].filter(m => METHODS[m]);
const state = {method: present.includes("cc") ? "cc" : "lower", scen: "ssp585", year: "2050"};
document.getElementById("methods").innerHTML = present.map(m =>
  `<label class="opt"><input type="radio" name="method" value="${m}" ${m === state.method ? "checked" : ""}>${METHODS[m].label}</label>`).join("");
let floodLayer = null, yhwLayer = null;
const rannData = __RANN__;
const rannLayer = rannData ? L.geoJSON(rannData, {style: {color: "#b5179e", weight: 1.5, dashArray: "4 4", fill: false}}) : null;
if (rannLayer) rannLayer.addTo(map);

function keyFor(method, scen, year) {
  if (scen === "today" || year === "today") return method === "cc" ? "rp100_nodrop_baseline__comparison" : `baseline__${method}`;
  return method === "cc" ? `rp100_nodrop_${scen}_${year}__comparison` : `${scen}_${year}__${method}`;
}
function overlay(run, color, opacity) {
  const g = L.layerGroup();
  for (const [tile, b] of Object.entries(run.tiles)) {
    L.imageOverlay(`overlays/${run.key}/${tile}.png`, [[b[0], b[1]], [b[2], b[3]]],
                   {opacity, interactive: false, className: color ? "recolour" : ""}).addTo(g);
  }
  return g;
}
function buttons(id, items, cur, ok, onpick) {
  const el = document.getElementById(id); el.innerHTML = "";
  for (const [v, lab] of items) {
    const b = document.createElement("button"); b.textContent = lab;
    b.className = v === cur ? "on" : ""; b.disabled = !ok(v);
    b.onclick = () => onpick(v); el.appendChild(b);
  }
}
function fmt(x) { return x == null ? "n/a" : x.toLocaleString("en-IN"); }
function ccUrl() {
  const c = map.getCenter(), z = Math.max(4, Math.min(12, map.getZoom()));
  if (state.scen === "today" || state.year === "today") return null;
  const pathway = {ssp245: "ssp2rcp45", ssp585: "ssp5rcp85"}[state.scen];
  return `https://coastal.climatecentral.org/map/${z}/${c.lng.toFixed(4)}/${c.lat.toFixed(4)}/?theme=sea_level_rise` +
    `&map_type=year&basemap=roadmap&contiguous=true&elevation_model=best_available&forecast_year=${state.year}` +
    `&pathway=${pathway}&percentile=p50&return_level=return_level_100&rl_model=coast_rp&slr_model=ipcc_2021_med`;
}
function refreshLink() {
  const a = document.getElementById("cc"), u = ccUrl();
  if (u) { a.href = u; a.className = ""; a.textContent = "Open this view in Climate Central ↗"; }
  else { a.removeAttribute("href"); a.className = "off"; a.textContent = "Climate Central has no 'today' (pick a year)"; }
}
function render() {
  const avail = (m, s, y) => !!RUN[keyFor(m, s, y)];
  if (!avail(state.method, state.scen, state.year)) {
    if (avail(state.method, state.scen, "2050")) state.year = "2050";
    else { state.scen = "today"; state.year = "today"; }
  }
  buttons("scen", SCEN, state.scen, s => avail(state.method, s, s === "today" ? "today" : (state.year === "today" ? "2050" : state.year)),
          s => { state.scen = s; state.year = s === "today" ? "today" : (state.year === "today" ? "2050" : state.year); render(); });
  buttons("year", YEARS, state.year, y => state.scen === "today" ? y === "today" : (y !== "today" && avail(state.method, state.scen, y)),
          y => { state.year = y; render(); });
  const run = RUN[keyFor(state.method, state.scen, state.year)];
  const op = +document.getElementById("op").value;
  if (floodLayer) map.removeLayer(floodLayer);
  floodLayer = overlay(run, null, op).addTo(map);
  const sep = run.separate_km2 ? ` (+ ${fmt(run.separate_km2)} km² Rann of Kutch, reported separately)` : "";
  document.getElementById("stat").innerHTML = `<b>${run.label}</b><br>India: <b>${fmt(run.km2)} km²</b> flooded${sep}`;
  document.getElementById("explain").innerHTML = METHODS[state.method].text;
  document.getElementById("leglab").textContent = (state.method === "cc" || NODROP) ? "Below 100-year flood level"
                                                                                    : "Flooded at the 100-year level";
  refreshLink();
}
document.querySelectorAll("input[name=method]").forEach(r => r.onchange = e => { state.method = e.target.value; render(); });
document.getElementById("op").oninput = e => floodLayer && floodLayer.eachLayer(l => l.setOpacity(+e.target.value));
document.getElementById("yhw").onchange = e => {
  if (yhwLayer) { map.removeLayer(yhwLayer); yhwLayer = null; }
  document.getElementById("legyhw").style.display = e.target.checked ? "" : "none";
  if (e.target.checked && RUN["yearly_high_water__rp1"]) {
    yhwLayer = overlay(RUN["yearly_high_water__rp1"], "blue", 0.9).addTo(map);
  }
};
document.getElementById("rann").onchange = e => rannLayer && (e.target.checked ? rannLayer.addTo(map) : map.removeLayer(rannLayer));
map.on("moveend", refreshLink);
render();
</script>
<style>.recolour { filter: hue-rotate(205deg) saturate(1.6) brightness(.55); }</style>
</body>
</html>
"""


if __name__ == "__main__":
    main()
