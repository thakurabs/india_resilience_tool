# Ranking Table redesign (mock-up)

Mock-up of the finished web-tool Ranking Table for selections that cross state and district
borders (change D2 and fixes G1/G7 in `docs/web_tool_change_proposals.md`).

- **Artifact URL:** https://claude.ai/artifact/4AbEdFNXQBHBCTALFVox1s
- **Slug:** `19a2353a-8f74-4c84-9c51-3765d4ccf7de`
- **Files:** `index.html` (self-contained page, data embedded); `data.json` (the same data, kept for
  regeneration).
- **Built:** 2026-12-08 from `IRT_DATA_DIR/processed_optimised` district and block masters (ensemble
  mean). The generating script ran from the session scratchpad and is not kept.

What the data holds, per metric, period and place: value, 1990–2010 baseline, rank in India, rank in
state, rank in district (blocks), and the India position band. Ranks put the worst first (lowest
first where `rank_higher_is_worse` is False in `india_resilience_tool/config/metrics_registry.py`);
ties share a rank. The band is the place's position among all Indian districts or blocks for that
scenario and period, cut into fifths. Rank in selection is computed in the page.

Example selections: Tier 1 cities (curated set, 8 districts in 7 states); a map selection across
Rajasthan, Gujarat and Madhya Pradesh (9 districts); blocks in Boudh and Jharsuguda, Odisha (8 blocks).
The published means still include TaiESM1 and CMCC-CM2-SR5 (known temperature-file faults).
