"""Build the city heat article from its template and the published outdoor WBGT data.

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
import json
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd

from india_resilience_tool.utils.naming import normalize_name

SLUG = "wbgt_outdoor_route_b_days_ge_32"
LINE = 150  # days a year, about five months; a display choice, not a medical limit
SLICES = {
    "base": ("historical", 1990, 2010),
    "b20": ("ssp245", 2020, 2040), "b40": ("ssp245", 2040, 2060), "b60": ("ssp245", 2060, 2080),
    "p20": ("ssp585", 2020, 2040), "p40": ("ssp585", 2040, 2060), "p60": ("ssp585", 2060, 2080),
}
ARTICLE = Path("docs/artifacts/city_heat_article")
CITIES = Path("docs/figures/wbgt_city_tiers/city_comparison.csv")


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
        facts[f"t{tier}_pct_b40"] = round(100 * facts[f"t{tier}_b40"] / size)
    facts["t3_pct_list"] = round(100 * ok.tier.eq(3).mean())
    facts["med_rise_b40"] = facts["med_b40"] - facts["med_base"]
    facts["gap_60"] = facts["n_p60"] - facts["n_b60"]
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


def check_claims(cities: pd.DataFrame, facts: dict[str, str]) -> list[str]:
    """Statements in words that must still hold; a failure means the wording needs an edit."""
    ok = cities.dropna(subset=["base"]); f = lambda key: int(facts[key])
    city = lambda name: ok[ok.custom_name.eq(name) & ok.tier.lt(3)].iloc[0]
    tier1 = ok[ok.tier.eq(1)]
    rise = (tier1.b40 - tier1.base)
    claims = {
        "almost all mid-century cities are Tier 3": f("t3_b40") / f("n_b40") > 0.9,
        "small cities only somewhat more likely than Tier 2": 0 < f("t3_pct_b40") - f("t2_pct_b40") < 15,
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


def main() -> int:
    """Build the article, or with ``--check`` report whether it is current."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bundle", type=Path, required=True, help="processed_optimised folder")
    parser.add_argument("--article", type=Path, default=ARTICLE)
    parser.add_argument("--cities", type=Path, default=CITIES)
    parser.add_argument("--check", action="store_true", help="compare only; write nothing")
    args = parser.parse_args()
    cities = load_cities(args.bundle, args.cities)
    facts = build_facts(cities, counts_by_model(args.bundle, cities, "p60"))
    failed = check_claims(cities, facts)
    for text in failed:
        print(f"WORDING NO LONGER HOLDS: {text}")
    outputs = {
        "facts.json": json.dumps(facts, indent=1, ensure_ascii=False) + "\n",
        "cities.js": cities_js(cities),
        "index.html": render((args.article / "article.template.html").read_text(encoding="utf-8"), facts),
    }
    stale = [n for n, text in outputs.items()
             if not (args.article / n).exists() or (args.article / n).read_text(encoding="utf-8") != text]
    if args.check:
        print("Out of date: " + ", ".join(stale) if stale else "Article is current")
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
