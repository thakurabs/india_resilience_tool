# Checks of the national coastal run, 22–23 November 2026 (CHG-0955)

Scripts ran against git-ignored `scratch/` inputs; the CSVs are their outputs.

- `elev_check.py`, `elev_check.csv` — Odisha deltas and Kolkata core: DeltaDTM against GEDTM30 and the
  Copernicus surface model, plus JRC Global Surface Water. Odisha: the three models agree (about
  2.1–2.4 m above the geoid) but 74% of the yearly-high-water land had never been seen wet. Kolkata
  core: DeltaDTM is the lowest model (4.1 m against 7.2 and 7.6 m), so the "building height kept"
  explanation is wrong. GEDTM30 v1.2's 0.1 scale tag is wrong: raw values are metres.
- `imported_level.py`, `imported_level_by_state.csv` — in v4, land at or above its own nearest-point
  level that flooded only because a higher level spread to it: 21.5% of yearly high water, 10.6% of
  the lower estimate nationally (led to CHG-0956).
- `smooth_compare_all.py`, `smooth_compare_all_summary.csv` — nearest-point vs 4-point IDW vs
  modified Shepard levels on all 96 tiles: visible steps 7,077 / 2,937 / 605 (lower estimate)
  (led to CHG-0957).
- `cc_compare_methods.py`, `cc_compare_methods_summary.csv` — the same level methods against Climate
  Central's people figures and map regions: the choice of blending moves people at the annual level
  by under 2 M and regional areas by under 2%.
