# Case study: How hot will India's cities get for people who work outside?

- **Title:** Extreme heat in Indian cities
- **Artifact URL:** https://claude.ai/artifact/NX2Gj9zzf6FmEyuUA6G25u
- **Slug:** `ae410222-3dfa-4b0e-8c22-62d2b89b3f48`
- **Status:** draft for the Use Cases tab of irt.resilience.org.in. Not approved for publication there.

A complete, self-contained case study in plain language for general readers (user ruling, 2026-12-29: each use case is its own
case study; the city WBGT study comes first). It is a living document. The wording is edited by hand; every number that comes from IRT data is generated.

| File | Role |
|---|---|
| `article.template.html` | **Edit this one.** The text, with `{{token}}` in place of each IRT number |
| `index.html`, `cities.js`, `facts.json` | Generated; do not edit. `facts.json` lists every available token and its value |
| `india.js` | Generated: State outlines and city positions for the map. Rebuild only if the boundaries or city list change, by adding `--map D:/projects/irt_data/states_4326.geojson` to the build command. Andaman and Nicobar Islands and Lakshadweep are enlarged |
| `city_heat_case_study_for_website.html` | Generated: **the one file to send to the website vendor.** Same page with data, map and image inside; always light; links open in a new tab. Only the Outfit font loads from Google Fonts |
| `img/patna.jpg` | Guest screenshot of dev.resilience.org.in (2026-12-26, Mean). Retake it by hand when the data or the app changes |

## Update it

Run from the repository root in the `irt` environment. Neither command downloads or computes climate data.

1. Check (writes nothing; exit code 1 means the article is out of date):

   ```powershell
   python -m tools.diagnostics.build_city_heat_article --bundle D:/projects/irt_data/processed_optimised --check
   ```

2. Rebuild `index.html`, `cities.js` and `facts.json`:

   ```powershell
   python -m tools.diagnostics.build_city_heat_article --bundle D:/projects/irt_data/processed_optimised
   ```

3. Update the artifact at the URL above from these files, then the website copy.

Run the check after every data release and every template edit. The builder also tests claims made in words, such as
"Mumbai's rise is the steepest", and the example cities in the charts. If new data breaks one, it names the claim and writes nothing until the text is edited.

## Method

- Source study: `docs/figures/wbgt_city_tiers/` (same roster, block matching, dot positions and headline, 67 to 696).
- Metric: `wbgt_outdoor_route_b_days_ge_32`, block level, **ensemble mean of all 18 models**. TaiESM1 and CMCC-CM2-SR5
  are included (user ruling, 2026-12-26). The article reports the range across single models, TaiESM1 included.
- Cities whose block has no published value are shown in grey and never counted as zero.

## Checks (2026-12-26)

- All 965 cities with data match irt.resilience.org.in (Mean) within its two-decimal rounding, for the baseline, SSP2-4.5
  2040-2060 and 2060-2080, and SSP5-8.5 2060-2080.
- Outside facts read at source: CarbonPlan explainer, ACGIH table (Cal/OSHA copy), ILO news release, Down To Earth.

## Design

The style is documented for reuse in [`../CASE_STUDY_STYLE_GUIDE.md`](../CASE_STUDY_STYLE_GUIDE.md).

- One grid: headings in a 300 px left column, all content in one right column, same outer edges for every section (user, 2026-12-29).
- Text sizes follow the technical documentation; headings use the website's blue `#0453a2` and gold `#d2b450`. Yellow to dark red is used only for heat.
- No photographs (user, 2026-12-29). The plainer earlier layout is in Git at `665d228`.
