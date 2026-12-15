# IRT colour rule options

Mock-up comparing three colour rules for the web tool's Ranking Table, Compare Portfolio and the
proposed hazard fingerprint (change C1 in `docs/web_tool_change_proposals.md`), side by side on
IRT's published district data, with a band-crowding measurement across the published metrics.

- **Artifact URL:** https://claude.ai/artifact/FbXgFXBJnRMARzamEiCrqp
- **Slug:** `76322276-e252-4b31-b642-7f6bd32259db`
- **Files:** `index.html` (self-contained page with the data embedded), plus `data.json` and `paths.json` (the same data as separate files, kept for regeneration). `data.json` holds district values and bands for six example metrics plus
  the crowding summary; `paths.json` holds simplified district outlines.
- **Built:** 2026-12-07 from `IRT_DATA_DIR/processed_optimised` district masters (ensemble mean)
  and district geometry. Generation scripts were run from the session scratchpad and are not kept;
  the rules they implement are stated on the page under "How this was made".

Rules compared:

1. **Today's Ranking Table:** percentile of the value within the state, recomputed per scenario and
   period, highest value always worst (vendor `parquetService.js` formula, checked live 2026-12-06).
2. **Option B:** the map's fixed range: five equal-width bands between the minimum and maximum of all
   scenario, period and statistic columns at district and block level (reproduces the live legend,
   Hot Days 0.00–364.90).
3. **Option C:** fixed national breaks at the 20th/40th/60th/80th percentiles of 1990–2010 district
   values; future values placed on the same breaks.

Options B and C reverse the colours for lower-is-worse metrics (proposed fix); today's rule is shown
as it behaves now.
