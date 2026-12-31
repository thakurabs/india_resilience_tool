# Map labels: zoom thresholds and disappearing names (US-MAP-LABEL-ZOOM)

**App:** `dev.resilience.org.in` · **Date:** 2026-11-24 · **Change:** CHG-1001
**Probes:** `qa/harness/map-label-thresholds.mjs`, `qa/harness/map-label-zoom-sweep.mjs`
**Run of record:** `qa/runs/2026-11-24_map-label-zoom/` (`thresholds.json`, `sweep_base.json`,
`sweep_fix.json`, screenshots)
**Method:** Headless Chromium at 1440×900 with the saved session. The map was driven and read through the
app's own `window.__debugMap` (MapLibre). Zoom was stepped with `jumpTo` at fixed centres, and each
step waited for the map to go idle before counting the labels MapLibre had actually drawn
(`queryRenderedFeatures` on each label layer). The vendor frontend source is not in this repo, so the
layer settings below were read from the live map style.

---

## The behaviour we expect

1. **Hidden when zoomed out.** Each name level has one zoom threshold. Below it, those names never show.
2. **Shown when zoomed in.** On the way in, names appear in order: states first, then districts, then
   blocks, each at its own fixed threshold.
3. **Once on, they stay on.** A name that is past its threshold does not drop out while you zoom or pan.
4. **The same in every mode.** National view, District mode and Block mode use the same thresholds.
   Selecting places changes what is emphasised, not when names appear.

The live map breaks rules 3 and 4 and only partly follows rules 1 and 2.

---

## Finding 1: each name level uses its own hard cut-off, with no fade

These are the label layers in the live style. They are the same in all modes unless noted.

| Name level | Map layer | Shown between zooms | Example of the cut |
|---|---|---|---|
| State names | `india-states-label` | **3.2 – 10** | 0 labels at zoom 3.0, then 25 at 3.25 |
| District names (District mode, or Block mode with only a State chosen) | `district-label` | **5.5 – 24** | 0 at 5.25, then 25 at 5.5 |
| Block names (Block mode, district chosen) | `district-label` (same layer, its threshold changes) | **7.2 – 24** | 0 at 7.0, then 8 at 7.25 |
| Neighbouring district names (Block mode) | `block-view-district-context-label` | **5.5 and up** | 0 at 5.25, then 19 at 5.5 |

- **The levels pop in and out.** Every threshold is an instant switch. No layer fades its text in or out.
- **It is deterministic.** Zooming out to the floor and back in gave the same counts at every
  zoom, so the behaviour does not depend on zoom history. The one exception was a 1-label difference at
  zoom 11 for districts.
- **The thresholds don't track on-screen size.** At zoom 7 the Mysuru blocks are about 90×70 px, which
  is big enough to name, yet they get no label until 7.2. At zoom 3.0 six states are about 90–100 px
  across and unlabelled.

## Finding 2: the same layer changes its threshold with the mode (breaks rule 4)

`district-label` starts at **5.5** in District mode and at **7.2** in Block mode, where it switches from
district names to block names. One layer serves two levels, so its threshold shifts whenever the mode
changes.

## Finding 3: in Block mode the selected district is never named (breaks rules 2 and 4)

The neighbouring-district layer deliberately leaves out the selected district (its filter excludes
`karnataka|mysuru`). Block names don't start until 7.2. So:

- **From zoom 5.5 to 7.2,** every neighbouring district is named, but the selected district (Mysuru) has
  **no name at all**. See `thr_m4_z7.png`.
- **From zoom 7.2 upward,** only its block names show. The district's own name never appears. One block
  happens to be called "Mysuru", which hides the gap in this example but not in others.

## Finding 4: names disappear after their threshold is crossed (breaks rule 3)

Inside each level's "shown" range, names still vanish as you zoom in. Each place gets **one label point**,
stored in a separate points source, and MapLibre only draws a label while that point is on screen.
Zoom in on a large area and its point slides out of view while the area still fills the screen.

| Level, centre | Share of large-enough places that were named |
|---|---|
| States, central India | 0.91 at z4–5 → 0.5 at z6.5 → **0 from z7.5**, although the state layer runs to z10 |
| Districts, Karnataka | 1.0 at z6.5 → 0.56 at z8 → 0.25 at z10 → **0 from z11.5** |
| Blocks, Mysuru | 1.0 at z8–9.5 → 0.4 at z11 → **0 from z12** |

**Pan grid (blocks).** Nine viewports were spread across Mysuru district at each zoom. The table counts
the viewports that showed no block name at all.

| Zoom | 10 | 11 | 12 | 13 | 14 |
|---|---|---|---|---|---|
| Viewports with no block name (of 9) | 0 | 4 | **8** | **9** | **9** |

## Finding 5: district names never appear in the national view

With no State selected, the district label points source is empty (0 features). Zooming in on the
national map therefore never reveals district names at any zoom. Names show only after a State is chosen.
**This needs a product decision:** is that intended, or should rule 2 also apply to the national view?

## Finding 6: state names switch off when you zoom in

State names have an upper limit (zoom 10). Because of Finding 4 they actually vanish from about zoom 7.5.
**This needs a product decision:** should state names stay on as quieter context when zoomed in, or hand
over to district names at a set zoom?

## Notes

- **Zoom floor.** The map's minimum zoom is −2, but it clamps at about **0.72** in a 1440×900 window, so
  "zoomed right out" means 0.72. Between 0.72 and 3.2 no names show, which follows rule 1.
- **Not tested:** other States and districts, narrow or mobile windows, and a real GPU browser.
- **Panels over the map.** Labels hidden under the filter bar, legend or profile card were counted as
  drawn, so the coverage figures above are slightly optimistic.

---

## Candidate fix tested in the page (no app change)

The probe added a label layer fed by the **polygons themselves**, not the point sources, using the same
text styling. MapLibre then places a label on the visible piece of each polygon in each tile, so a
place that fills the screen keeps its name. (The test layer had no minimum zoom, so ignore its
low-zoom counts. Only the "stays on" side was being tested.)

| Check | Current | With polygon labels |
|---|---|---|
| Blocks: viewports with no name at z12 / z13 / z14 (of 9) | 8 / 9 / 9 | **3 / 3 / 4** |
| Blocks: viewports where one block fills the screen unnamed, z12–14 | 3–5 | **0** |
| Districts named at z11.5–16 | 0 | **1.0 coverage from z12.5** |
| States named from z9 | 0 | still 0. Suspected cause: the state vector tiles stop at a low zoom and are overzoomed. Not verified |

---

## Recommended behaviour (requirement for the vendor)

1. **Set one threshold table for all modes.** This starting proposal is based on the on-screen sizes
   measured here, to be tuned:
   - State names: on from zoom **3.5**.
   - District names: on from **6**. At zoom 6, 20 of 31 Karnataka districts are at least 80×24 px.
   - Block names: on from **8**. At zoom 8, 9 of 9 Mysuru blocks are large enough.
   - Whether state names switch off above some zoom is the Finding 6 decision. If they do, overlap them
     with district names by about one zoom level, so there is never a zoom with neither.
2. **Use a separate layer per level.** Give block names their own layer, not the reused
   `district-label`, so no level's threshold depends on the mode.
3. **Always name the selected places.** In Block mode, show the selected district's name, emphasised,
   until its block names take over. Don't filter it out of the district names.
4. **Once on, stay on.** Label from the polygon geometry, or recompute a label point inside the visible
   part of each place after every pan or zoom. Don't rely on a single precomputed point per place.
5. **Fade, don't pop.** Ramp text opacity over about 0.25–0.5 zoom at each threshold
   (`text-opacity` interpolated on zoom).
6. **Let the higher level win collisions.** Where two levels overlap, use `symbol-sort-key` so the
   higher-level name is kept.
7. **Acceptance test.** Re-run `node qa/harness/map-label-thresholds.mjs` and
   `node qa/harness/map-label-zoom-sweep.mjs`. Expect each level to switch on at its agreed zoom in every
   mode, coverage to stay high after its threshold, and no viewport where one place fills the screen
   unnamed.
