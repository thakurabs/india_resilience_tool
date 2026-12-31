"""Build the city heat case study from its template and the published outdoor WBGT data.

The article lives in ``docs/artifacts/city_heat_article/``. Edit the wording in
``article.template.html``; every number there is a ``{{token}}`` filled from the
bundle, so a data release updates the text, table, charts and figure together.

Statistic: ensemble mean of all published models (no model is left out).
Baseline 1990-2010; metric is annual days with outdoor WBGT >= 32 C, block level.
Counts use the published values unrounded, as ``plot_wbgt_city_comparison`` does.
Cities whose block has no published value stay null and are never counted as zero.

``--check`` writes nothing and exits 1 if the committed files are out of date.
"""

from __future__ import annotations

import argparse
import base64
import json
import re
from concurrent.futures import ThreadPoolExecutor
from html import escape
from pathlib import Path

import pandas as pd

from india_resilience_tool.utils.naming import normalize_name

SLUG = "wbgt_outdoor_route_b_days_ge_32"
STANDALONE = "city_heat_case_study_for_website.html"
LINE = 150  # days a year, about five months; a display choice, not a medical limit
SLICES = {
    "base": ("historical", 1990, 2010),
    "b20": ("ssp245", 2020, 2040), "b40": ("ssp245", 2040, 2060), "b60": ("ssp245", 2060, 2080),
    "p20": ("ssp585", 2020, 2040), "p40": ("ssp585", 2040, 2060), "p60": ("ssp585", 2060, 2080),
}
ARTICLE = Path("docs/artifacts/city_heat_article")
CITIES = Path("docs/figures/wbgt_city_tiers/city_comparison.csv")
# Example cities named in the charts: a spread of regions and of low to high values.
TIER2_EXAMPLES = ["Guntur", "Patna", "Surat", "Lucknow", "Kochi", "Nagpur", "Jaipur", "Bhopal", "Coimbatore", "Mysuru"]
TIER3_EXAMPLES = ["Karaikudi", "Thenali", "Ramanathapuram", "Kharagpur", "Muzaffarpur", "Akola", "Alappuzha", "Tirupati",
                  "Hassan", "Shimla"]


def load_cities(bundle: Path, roster: Path) -> pd.DataFrame:
    """Join the study's fixed city roster to the published block means."""
    cities = pd.read_csv(roster)[["custom_name", "state_name", "tier", "plot_x", "plot_y", "join_key"]]
    paths = sorted((bundle / "metrics" / SLUG / "masters" / "admin" / "block").glob("*.parquet"))
    if not paths:
        raise FileNotFoundError(f"No block masters for {SLUG} under {bundle}")
    blocks = pd.concat([pd.read_parquet(p) for p in paths], ignore_index=True)
    blocks["join_key"] = blocks[["state", "district", "block"]].fillna("").map(normalize_name).agg("|".join, axis=1)
    columns = {f"{SLUG}_days__{s}__{a}-{b}__mean": name for name, (s, a, b) in SLICES.items()}
    wanted = blocks.loc[blocks.join_key.isin(cities.join_key), ["join_key", "block_key", *columns]]
    merged = cities.merge(wanted.rename(columns=columns), on="join_key", how="left",
                          validate="many_to_one", indicator=True)
    if not merged._merge.eq("both").all():
        raise ValueError(f"Cities without a block: {merged.loc[merged._merge.ne('both'), 'custom_name'].tolist()}")
    names = list(SLICES)
    merged[names] = merged[names].astype(float)
    partial = merged[names].isna().any(axis=1) & merged[names].notna().any(axis=1)
    if partial.any():
        raise ValueError("Some cities have values in only some periods")
    return merged.drop(columns="_merge")


def counts_by_model(bundle: Path, cities: pd.DataFrame, name: str) -> pd.Series:
    """Cities at or above the line in each single model, for one scenario-period."""
    scenario, start, end = SLICES[name]
    keys = set(cities.block_key.dropna())

    def read(path: Path) -> pd.DataFrame:
        frame = pd.read_parquet(path)
        key = next(c for c in ("block_key", "district_key") if c in frame.columns)
        frame = frame[frame[key].isin(keys) & frame.scenario.eq(scenario) & frame.year.between(start, end)]
        return frame.groupby([key, "model"]).value.mean().rename_axis(["block_key", "model"]).reset_index()

    paths = sorted((bundle / "metrics" / SLUG / "yearly_models" / "admin" / "block").glob("*.parquet"))
    with ThreadPoolExecutor(6) as pool:
        frames = [f for f in pool.map(read, paths) if not f.empty]
    merged = cities[["block_key"]].merge(pd.concat(frames, ignore_index=True), on="block_key")
    return merged.value.ge(LINE).groupby(merged.model).sum().sort_values()


def build_facts(cities: pd.DataFrame, per_model: pd.Series) -> dict[str, str]:
    """Every number the template may use, formatted for prose."""
    ok = cities.dropna(subset=["base"])
    over = lambda frame, name: int(frame[name].ge(LINE).sum())
    facts: dict[str, object] = {"n_all": f"{len(cities):,}", "n_ok": len(ok), "n_missing": len(cities) - len(ok)}
    unique = ok.drop_duplicates("join_key")
    for name in SLICES:
        facts[f"n_{name}"] = over(ok, name)
        facts[f"med_{name}"] = round(ok[name].median())
        facts[f"blk_{name}"] = over(unique, name)
        for tier in (1, 2, 3):
            facts[f"t{tier}_{name}"] = over(ok[ok.tier.eq(tier)], name)
    for tier in (1, 2, 3):
        size = int(ok.tier.eq(tier).sum())
        facts[f"t{tier}_all"] = int(cities.tier.eq(tier).sum())
        facts[f"t{tier}_ok"] = size
        for name in ("base", "b40", "p60"):
            facts[f"t{tier}_pct_{name}"] = round(100 * facts[f"t{tier}_{name}"] / size)
    facts["t3_pct_list"] = round(100 * ok.tier.eq(3).mean())
    facts["med_rise_b40"] = facts["med_b40"] - facts["med_base"]
    facts["gap_60"] = facts["n_p60"] - facts["n_b60"]
    facts["low_p60"] = int(ok.p60.lt(50).sum())
    facts["ratio_b40"] = round(facts["n_b40"] / facts["n_base"], 1)
    for state, frame in ok.groupby("state_name"):
        tag = re.sub(r"\W+", "_", state.lower())
        facts[f"st_{tag}_all"] = len(frame)
        for name in ("base", "b40", "p60"):
            facts[f"st_{tag}_{name}"] = over(frame, name)
            facts[f"stmed_{tag}_{name}"] = round(frame[name].median())
    for row in ok[ok.tier.lt(3)].itertuples():
        tag = re.sub(r"\W+", "_", row.custom_name.lower())
        for name in SLICES:
            facts[f"c_{tag}_{name}"] = round(getattr(row, name))
    facts.update(m_n=len(per_model), m_low=int(per_model.min()), m_high=int(per_model.max()),
                 m_high_name=per_model.index[-1], m_second=int(per_model.iloc[-2]))
    return {key: str(value) for key, value in facts.items()}


def heat_class(days: float) -> int:
    """Heat colour class 0-4, cut at 50, 100, 150 and 200 days, as in the figure."""
    return min(4, int(days // 50))


def range_rows(cities: pd.DataFrame, tier: int, names: list[str] | None = None, full: int = 280) -> str:
    """Static chart rows for one tier: three dots per city on a 0-to-``full`` day track."""
    frame = cities.dropna(subset=["base"]).loc[lambda d: d.tier.eq(tier)]
    if names is not None:
        frame = frame[frame.custom_name.isin(names)]
        if sorted(frame.custom_name) != sorted(names):
            raise ValueError(f"Tier {tier} examples must each match exactly one city with data")
    if frame[["base", "b40", "p60"]].max(axis=None) > full:
        raise ValueError(f"A value is above the {full}-day track")
    rows = []
    for r in frame.sort_values("b40", ascending=False).itertuples():
        at = [100 * v / full for v in (r.base, r.b40, r.p60)]
        dots = "".join(f'<b class="h{heat_class(v)} d{i}" style="left:{x:.1f}%"></b>'
                       for i, (v, x) in enumerate(zip((r.base, r.b40, r.p60), at)))
        rows.append(f'<div class="rg"><span>{escape(r.custom_name)}<small>{escape(r.state_name)}</small></span>'
                    f'<div class="tr"><i style="left:{at[0]:.1f}%;width:{at[2] - at[0]:.1f}%"></i>{dots}</div>'
                    f"<em>{round(r.base)}</em><em>{round(r.b40)}</em><em>{round(r.p60)}</em></div>")
    return "\n".join(rows)


def india_js(states: Path, roster: Path) -> str:
    """State outlines (the tool's own boundaries, simplified) and city positions for the map."""
    import geopandas as gpd  # only needed when the map file is rebuilt

    k, scale = 0.9205, 20  # cos(23 deg), pixels per degree
    point = lambda lon, lat: (round((lon - 68) * k * scale, 1), round((37.3 - lat) * scale, 1))
    shapes = gpd.read_file(states).to_crs(4326)
    paths = []
    for name, geom in zip(shapes.state_name, shapes.geometry.buffer(0)):
        if name.startswith(("Andaman", "Lakshadweep")):  # enlarged, or they vanish at this size
            geom = geom.buffer(0.07)
        parts = getattr(geom.simplify(0.03), "geoms", [geom.simplify(0.03)])
        rings = [part.exterior.coords for part in parts if part.area > 0.0004]
        if not rings:
            raise ValueError(f"{name} would be missing from the map")
        paths.append("".join("M" + "L".join("{} {}".format(*point(x, y)) for x, y, *_ in ring) + "Z" for ring in rings))
    cities = pd.read_csv(roster)
    spots = [point(lon, lat) for lon, lat in zip(cities.long, cities.lat)]
    return ("/* Generated by tools/diagnostics/build_city_heat_article.py --map. SPOTS follows the order of CITIES. */\n"
            f"const INDIA={json.dumps(paths, separators=(',', ':'))};\nconst SPOTS={json.dumps(spots, separators=(',', ':'))};\n")


def state_bars(cities: pd.DataFrame, smallest: int = 30) -> str:
    """Static bars: share of each State's cities at or above the line, baseline and mid-century.

    Delhi is left out: its entries are New Delhi and localities of the same city, not separate
    cities. States where no city reaches the line in either period are left out too.
    """
    rows = []
    for state, frame in cities.dropna(subset=["base"]).groupby("state_name"):
        reaches = frame[["base", "b40"]].ge(LINE).any(axis=None)
        if state != "Delhi" and len(frame) >= smallest and reaches:
            rows.append((frame.b40.ge(LINE).mean(), state, int(frame.base.ge(LINE).sum()), int(frame.b40.ge(LINE).sum()), len(frame)))
    return "\n".join(
        f'<div class="st"><span>{escape(state)}</span><div><i style="width:{100 * now / size:.1f}%"></i>'
        f'<u style="width:{100 * past / size:.1f}%"></u></div><em>{past} → {now} of {size}</em></div>'
        for _, state, past, now, size in sorted(rows, reverse=True))


def check_claims(cities: pd.DataFrame, facts: dict[str, str]) -> list[str]:
    """Statements in words that must still hold; a failure means the wording needs an edit."""
    ok = cities.dropna(subset=["base"]); f = lambda key: int(facts[key])
    city = lambda name: ok[ok.custom_name.eq(name) & ok.tier.lt(3)].iloc[0]
    tier1 = ok[ok.tier.eq(1)]
    rise = (tier1.b40 - tier1.base)
    claims = {
        "almost all mid-century cities are Tier 3": f("t3_b40") / f("n_b40") > 0.9,
        "Tier 2 and Tier 3 shares are close at mid-century": abs(f("t3_pct_b40") - f("t2_pct_b40")) < 10,
        "more than four in ten Tier 2 cities at mid-century": 40 < f("t2_pct_b40") < 50,
        "the metros above the line at mid-century are Ahmedabad, Kolkata and New Delhi":
            set(tier1[tier1.b40.ge(LINE)].custom_name) == {"Ahmedabad", "Kolkata", "New Delhi"},
        "Mumbai is just below the line at mid-century": 140 <= city("Mumbai").b40 < LINE,
        "no metro is above the line in the baseline": f("t1_base") == 0,
        "Patna and Lucknow cross by mid-century": all(city(n).base < LINE and city(n).b40 > 160 for n in ("Patna", "Lucknow")),
        "Shimla and Hassan stay low": ok[ok.custom_name.isin(["Shimla", "Hassan"])].p60.max() < 20,
        "Kochi nearly doubles": 1.7 < city("Kochi").b40 / city("Kochi").base < 2,
        "Bengaluru and Pune stay below 100 days everywhere": all(city(n)[list(SLICES)].max() < 100 for n in ("Bengaluru", "Pune")),
        "Ahmedabad and Kolkata start below and cross by 2020-2040": all(city(n).base < LINE <= city(n).b20 for n in ("Ahmedabad", "Kolkata")),
        "Mumbai has the steepest Tier 1 rise": tier1.loc[rise.idxmax(), "custom_name"] == "Mumbai",
        "West Bengal and Andhra Pradesh lead the baseline": set(ok[ok.base.ge(LINE)].state_name.value_counts().index[:2]) == {"West Bengal", "Andhra Pradesh"},
        "Mangaluru more than doubles": city("Mangaluru").b40 > 2 * city("Mangaluru").base,
        "the two paths are close in 2020-2040": abs(f("n_p20") - f("n_b20")) < 0.1 * f("n_b20"),
        "New Delhi crosses between 2020-2040 and 2040-2060": city("New Delhi").b20 < LINE <= city("New Delhi").b40,
        "almost seven times as many by mid-century": 6.5 <= f("n_b40") / f("n_base") < 7,
        "Guntur at mid-century is about seven months": 205 <= city("Guntur").b40 < 229,
        "the middle city gains more than six weeks": 42 < f("med_rise_b40") < 49,
        "every single model shows more cities than the baseline": f("m_low") > 2 * f("n_base"),
        "about a tenfold rise, also by unique block": all(9 <= f(a) / f(b) <= 11.5 for a, b in (("n_p60", "n_base"), ("blk_p60", "blk_base"))),
    }
    return [text for text, holds in claims.items() if not holds]


def render(template: str, facts: dict[str, str]) -> str:
    """Fill ``{{token}}`` placeholders; an unknown token is an error."""
    missing = sorted({t for t in re.findall(r"\{\{(\w+)\}\}", template) if t not in facts})
    if missing:
        raise KeyError(f"Template tokens with no value: {missing}")
    return re.sub(r"\{\{(\w+)\}\}", lambda m: facts[m.group(1)], template)


def cities_js(cities: pd.DataFrame) -> str:
    """City records for the interactive figure, in the approved figure's positions."""
    rows = [[r.custom_name, r.state_name, int(r.tier), round(r.plot_x, 4), round(r.plot_y, 4),
             *[None if pd.isna(getattr(r, n)) else round(getattr(r, n), 4) for n in SLICES]] for r in cities.itertuples()]
    body = ",\n".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in rows)
    return ("/* Generated by tools/diagnostics/build_city_heat_article.py. [city, state, tier, x, y, then days a year: "
            + ", ".join(f"{s} {a}-{b}" for s, a, b in SLICES.values()) + f"]; null = no data */\nconst CITIES=[\n{body}\n];\n")


def standalone(page: str, article: Path, scripts: dict[str, str], image: str = "patna.jpg") -> str:
    """One self-contained file for the website vendor: data, map and image inside the page.

    Always light, like the website; links open in a new tab so they work inside a frame.
    """
    def swap(text: str, old: str, new: str) -> str:
        if text.count(old) != 1:
            raise ValueError(f"Expected exactly one {old!r} in the page")
        return text.replace(old, new)

    for name, code in scripts.items():
        page = swap(page, f'<script src="{name}"></script>', f"<script>\n{code}</script>")
    encoded = base64.b64encode((article / "img" / image).read_bytes()).decode("ascii")
    page = swap(page, f'src="img/{image}"', f'src="data:image/jpeg;base64,{encoded}"')
    page = re.sub(r'<meta name="claude:search" content="([^"]*)">', r'<meta name="description" content="\1">', page)
    page = swap(page, '<html lang="en">', '<html lang="en" data-theme="light">')
    return swap(page, '<meta charset="utf-8">', '<meta charset="utf-8"><base target="_blank">')


def main() -> int:
    """Build the article, or with ``--check`` report whether it is current."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bundle", type=Path, required=True, help="processed_optimised folder")
    parser.add_argument("--article", type=Path, default=ARTICLE)
    parser.add_argument("--cities", type=Path, default=CITIES)
    parser.add_argument("--map", type=Path, metavar="STATES", help="also rebuild india.js from this State boundary file")
    parser.add_argument("--check", action="store_true", help="compare only; write nothing")
    args = parser.parse_args()
    cities = load_cities(args.bundle, args.cities)
    facts = build_facts(cities, counts_by_model(args.bundle, cities, "p60"))
    failed = check_claims(cities, facts)
    for text in failed:
        print(f"WORDING NO LONGER HOLDS: {text}")
    tables = {"state_bars": state_bars(cities), "range_t1": range_rows(cities, 1), "range_t2": range_rows(cities, 2, TIER2_EXAMPLES),
              "range_t3": range_rows(cities, 3, TIER3_EXAMPLES)}
    outputs = {
        "facts.json": json.dumps(facts, indent=1, ensure_ascii=False) + "\n",
        "cities.js": cities_js(cities),
        "index.html": render((args.article / "article.template.html").read_text(encoding="utf-8"), facts | tables),
    }
    if args.map:
        outputs["india.js"] = india_js(args.map, args.cities)
    map_js = outputs.get("india.js") or (args.article / "india.js").read_text(encoding="utf-8")
    outputs[STANDALONE] = standalone(outputs["index.html"], args.article, {"cities.js": outputs["cities.js"], "india.js": map_js})
    stale = [n for n, text in outputs.items()
             if not (args.article / n).exists() or (args.article / n).read_text(encoding="utf-8") != text]
    if args.check:
        print("Out of date: " + ", ".join(stale) if stale else "Case study is current")
        return 1 if stale or failed else 0
    if failed:
        print("Nothing written. Edit the template and the matching claim, then rebuild.")
        return 1
    for name in stale:
        (args.article / name).write_text(outputs[name], encoding="utf-8", newline="\n")
    print(f"Updated: {', '.join(stale) or 'nothing'} | counts " + ", ".join(f"{n}={facts['n_' + n]}" for n in SLICES))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
