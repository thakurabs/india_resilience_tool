# IRT launch deck (miniature launch, State-government-hosted)

**Status:** v3 built 2026-12-08: the v1 slides (cover → uses) followed by the curtain launch as the **last** slide, revealing a styled QR code with the IRT emblem (8 slides). Not published as an artifact yet (add URL and slug here on first publish).

**Present from:** `irt_launch.html` (any browser, offline). Arrow keys / click to advance, `N` speaker notes, `F` fullscreen.
**Rebuild:** `python3 docs/presentations/irt_launch/build_standalone.py` (edit `project/slides/*.html`, `project/deck.css`, `project/deck.json`, not the HTML).
**Maps:** `make_maps.py` (Windows irt env) → `assets/maps/`. **Screens:** captured from dev.resilience.org.in on 2026-12-07 with throwaway Playwright scripts (session scratchpad); upload used `assets/screens/demo_sites.csv` (five example plants), which added them to the dev account's portfolio. **Logos:** `assets/logos/` (IRT, Resilience Actions lockup; QR code for irt.resilience.org.in generated with the npm `qrcode` package).

**Audience:** senior officials and large corporates. **Slot:** 5–10 minutes (build for ~7).
**Pitch:** national (all of India is live), host State acknowledged, not featured.
**Walkthrough:** recorded (screen capture / screenshot sequence), live site as backup only.

## v3 run of show (2026-12-08, second round of organiser feedback)

Feedback: the curtain raiser should be the **last** slide, preceded by the earlier deck; the curtain should **lift and open to the sides**, exposing a **fancy QR code with the IRT logo in the centre**.

Order: cover (45°C reveal) · why · what · walkthrough: district officer · walkthrough: company · findings · uses · **curtain**. The old close slide is dropped (its QR moved behind the curtain).

Curtain slide: closed curtain with plaque → next/click → each half gathers up and out to its top outer corner (clip-path sweep, 3 s) → QR plate (clickable link to irt.resilience.org.in, opens a new tab) with "India Resilience Tool is live", URL and "Scan, or click, to explore…". Demo script in its speaker notes.

QR: `make_qr.js` (npm `qrcode`, error correction H, 4-module quiet zone, gradient rounded modules, navy finders, emblem `assets/logos/irt_icon.png` cropped from `IRT_logo_9.png`) → `assets/logos/qr_irt_fancy.svg`. Decoded with jsQR on 2026-12-08: alone, from the full 1920×1080 slide and from three crops, all → `https://irt.resilience.org.in`. An accent inside the finder cores broke decoding; keep them solid. Test with real phones before the event.

## v2 run of show (2026-12-08, superseded)

Feedback: "a brief 5 to 6 slide deck that includes a curtain opening to expose the link that will be clicked to mark the launch. We will then show the tool online."

1. **Curtain** (slide 1): closed stage curtain with a "Launch of India Resilience Tool" plaque → next/click opens it → **Launch the tool** button (irt.resilience.org.in). The chief guest's click opens the live tool in a new tab. Clicks elsewhere on the open stage do not change slide (`.no-advance`).
2. **Live demo** in that tab (script in slide 1's speaker notes).
3. Back to the deck: why it matters · what IRT is (with a one-line "map · profile · rank · upload · compare · download" recap) · what the data shows for India · where it can be used · close (URL + QR).

The live site redirects to `/login` when not signed in (checked 2026-12-07): **sign in beforehand in the presenting browser.** The two walkthrough slides (`walk-district.html`, `walk-company.html`) stay in `project/slides/` as backup but are out of `deck.json` order.

## v1 outline (2026-12-07, superseded)

1. Curtain raiser — national map, hot days now → 2050s reveal; "Every district and block in India can now see its climate future."
2. Why it matters — State/district action plans; RBI 2023 survey (~95% of financial institutions report inadequate climate-risk data; `docs/technical_guidance_note.md` §1).
3. What IRT is — ~60 hazard indicators · every district and block · 3 future periods × 2 scenarios.
4. Walkthrough 1 — district officer: national map → district profile → trend with model range → rank within State.
5. Walkthrough 2 — company with sites: upload sites → Compare Portfolio → download.
6. What the data shows for India — 2–3 national findings (below).
7. Where it can be used.
8. Close — URL, QR code, ask.

Left out on purpose: Change Percentile / Level of Change columns, Curated Data Sets, Sector-wise tab, Ask IRT, population (not live on the web tool).

## Slide 6 candidate findings

**Decision (2026-12-07, revised same day):** deck numbers use **all models**, matching
what the web tool shows; the TaiESM1 effect is judged too small to matter in a 5-minute
talk. (An earlier same-day decision to exclude TaiESM1 is superseded.) The defect
below still needs its own fix. The rain finding (below) is judged weak
for the launch; warm nights is the proposed replacement (pending confirmation).

Computed by `analysis/national_findings.py` from the published bundle
(`D:/projects/irt_data/processed_optimised`), district level, baseline 1990–2010 vs
mid-century 2040–2060 unless stated; pairs are SSP2-4.5 / SSP5-8.5. "All" = every
published model (reproduces the web tool's `Mean`); "excl." = TaiESM1 dropped (see defect below).
Outputs: `analysis/national_findings_all_models.json`, `analysis/national_findings_excl_taiesm1.json`.

| Finding | Baseline | Mid-century, all | Mid-century, excl. TaiESM1 | Model agreement (excl.) |
|---|---|---|---|---|
| Districts whose hottest day of the year (TXx) is ≥45°C | 60 | 312 / 354 | 251 / 319 | 22 of 22 models: more districts |
| Districts with ≥100 days/yr above 35°C | 257 (261 excl.) | 461 / 503 | 432 / 466 | 22 of 22 models: more districts |
| Wettest day of the year, typical district | 49.7 mm | +12.1% / +14.6% | +12.1% / +14.6% | 23 of 23 models: heavier |
| Very heavy rain days (≥20 mm), typical district | 16.9 days | +14.9% / +19.2% | +15.3% / +19.9% | 20–21 of 23 models: more |
| Longest dry spell, typical district | 86.9 days | +0.3 / +0.8 days | +0.5 / +1.0 days | 12–14 of 23: no agreement (= "no clear change") |

**Where the ≥45°C hottest-day districts are (excl. TaiESM1; baseline → SSP2-4.5 / SSP5-8.5):**
the core today is central India and the eastern Indo-Gangetic plain; by mid-century it
spreads north-west into Punjab, Haryana, Delhi and Gujarat and east into Jharkhand and Odisha.

| State | Baseline | Mid, SSP2-4.5 | Mid, SSP5-8.5 |
|---|---|---|---|
| Uttar Pradesh | 16 | 49 | 63 |
| Madhya Pradesh | 11 | 47 | 50 |
| Rajasthan | 5 | 36 | 40 |
| Chhattisgarh | 10 | 23 | 27 |
| Maharashtra | 10 | 21 | 23 |
| Telangana | 2 | 14 | 20 |
| Haryana | 0 | 9 | 19 |
| Punjab | 2 | 16 | 19 |
| Gujarat | 0 | 14 | 15 |
| Delhi | 0 | 0 | 11 |
| Jharkhand | 0 | 7 | 10 |
| Odisha | 1 | 6 | 9 |
| Bihar | 3 | 8 | 8 |
| West Bengal | 0 | 1 | 3 |
| Karnataka | 0 | 0 | 2 |
| **Total** | **60** | **251** | **319** |

**Candidate finding 3, warm nights (excl. TaiESM1):** districts with ≥120 nights/yr
above 25°C go from **155 → 449 / 521**; 22 of 22 models show more such districts
(per-model 180–696 / 268–700). Typical district: 78 → 131 / 144 nights.

**Finding 2, humid heat:** reuse the World Cities Day figure
(`docs/figures/wbgt_city_tiers/`): cities with ≥150 days/yr of outdoor WBGT ≥32°C,
**67 → 696** of 965 cities, 2060–2080, SSP5-8.5 (published ensemble, block level).
All 18 WBGT models show more such cities (per-model 532–914 on this script's
support). Dropping TaiESM1 lowers the late count by roughly 4% on this script's
support (646 → 622); this script's city support (900) differs from the figure's
(965), so it does not reproduce 67 → 696 exactly.

40°C days: no published "days ≥40°C" metric exists; TXx (hottest day) is the
closest published indicator.

## Data defect found: TaiESM1 temperature (2026-12-07)

In `yearly_models`, TaiESM1 jumps at the historical → SSP boundary (2014 → 2015):
TXx +7–8°C vs other models from 2015 on (≈ normal before); 35°C days +120–185 days/yr;
outdoor WBGT ≥32°C days +80–115 days/yr. Its *historical* `tas` runs ≈ +4°C and
`tasmin` winter mean ≈ +10°C vs other models, then ≈ normal in SSP — consistent with
swapped or mislabelled temperature variables. TaiESM1 is absent from wet-bulb metrics.
Effect on the published ensemble mean: e.g. 35°C-day median change +28.4 vs +21.2 days
(SSP2-4.5) with and without TaiESM1. Not yet traced to source files or reported; no fix applied.

## Rebuild

```bash
# WSL → Windows irt env, from the repo root; reads the bundle only, writes the two JSONs
PY=/mnt/c/Users/22015611/AppData/Local/miniconda3/envs/irt/python.exe
A=docs/presentations/irt_launch/analysis
$PY $A/national_findings.py --bundle D:/projects/irt_data/processed_optimised --out $A/national_findings_all_models.json
$PY $A/national_findings.py --bundle D:/projects/irt_data/processed_optimised --out $A/national_findings_excl_taiesm1.json --exclude-models TaiESM1
```
