# IRT vendor QA — issue log

Last updated: 2026-11-04

This log tracks every issue found while testing the vendor's build on dev.resilience.org.in. It covers 16 issues on the current build and 15 from earlier rounds that haven't been re-checked.

- **Status:** *Found* means it was observed but not written up for the vendor yet. *Written up* means a vendor-ready write-up exists. *Sent* means it went to the vendor. *Partly fixed* means a retest confirmed some of the requested fix and the rest is still open. *Fixed* means it was retested and confirmed fixed. *Withdrawn* means it was dropped after a later check.
- **Severity** is the QA call. *Blocker* stops a core task. *Major* gives a wrong or misleading result, or makes a core task slow. *Minor* is friction or polish.
- **Rule for write-ups:** each issue gets one firm resolution, never a list of options.
- Numbers quoted (ranges, timings, values) match the data on dev at test time. They will shift if the vendor republishes.

## Current build: all issues

Of the 16 issues on the current build, 1 is fixed, 2 are partly fixed (MAP-01, MAP-02), 1 is withdrawn (MAP-05), 2 have been sent (LBL-01, RND-01), 5 are written up but not sent, and the rest are found only.

| ID | Issue | Severity | Status | Found on |
| --- | --- | --- | --- | --- |
| MAP-01 | Map click locks the screen for 2–6 s behind “Loading Data…”; now only a State-click zoom stutter remains | Major | Partly fixed | 2026-10-24 |
| MAP-02 | Clicking a selected area doesn't deselect it | Major | Partly fixed | 2026-10-24 |
| MAP-03 | Map re-zooms on every selection change; target pan/zoom behaviour defined | Major | Written up | 2026-10-24 |
| MAP-04 | Full selection is visible nowhere; dropdown shows one State's picks | Major | Found | 2026-10-24 |
| MAP-05 | Each dropdown tick freezes the page for about 0.5 s | Minor | Withdrawn | 2026-10-24 |
| MAP-06 | Escape doesn't close dropdowns | Minor | Found | 2026-10-24 |
| PRF-01 | Resilience Profile doesn't consistently show the unit the user is working on | Major | Written up | 2026-11-04 |
| RNK-01 | Ranking Table positions and headers wrong for multi-State selections | Major | Fixed | 2026-10-24 |
| RNK-02 | Ranking Table: last column cut off; “Add to Analysis” text overflows (unconfirmed) | Minor | Found | 2026-10-30 |
| LEG-01 | Change from baseline: map is one colour, legend shows absolute values | Major | Written up | 2026-10-26 |
| LEG-02 | Selection-based: scale covers only selected States; map blanks with no picks | Major | Written up | 2026-10-26 |
| LEG-03 | User Defined: silent clamping, equal values, overlapping labels, no Apply | Major | Written up | 2026-10-26 |
| LEG-04 | Automatic scale ends set by impossible values | Major | Found | 2026-10-26 |
| LEG-05 | Out-of-range “no colour” looks the same as “no data” | Minor | Found | 2026-10-26 |
| LBL-01 | Map labels hard to read, wrongly ranked, colliding | Major | Sent | 2026-10-26 |
| RND-01 | Dimmed area outside the selected State has a straight seam | Minor | Sent | 2026-10-26 |

## Map selection and interaction

These six issues come from testing district and block selection across States, both from the dropdowns and from the map, on 2026-10-24.

**MAP-01: Map click locks the screen for 2–6 s.** Every map click covers the whole screen with a blurred “Loading Data…” overlay for 2.1–5.8 s. The delay is in the browser, not the server: each API request takes 25–70 ms. The requests start 0.45–0.6 s after the click, and the overlay stays up 1.5–4.7 s after they return.
*Retest 2026-11-04 (same six clicks, four runs):* the full-screen overlay is gone; a small non-blocking “Updating map…” indicator shows at the top right for 1.3–3.3 s (medians). District clicks no longer move the map; State clicks zoom to the State, as MAP-03 rows 2–3 require. The State chips and District box update 20–110 ms after the click. A browser profile puts nearly all remaining main-thread time in map drawing, with the app's own code under 60 ms; the harness draws the map in software, so its freeze timings (about 0.4 s per click) overstate real hardware and are not reported. On a real machine, clicks feel immediate except one thing: from a fresh landing, the zoom after a State click visibly stalls partway through (harness frames stalled 467, 300 and 183 ms during the zoom).
*Remaining item (written up 2026-11-04):* **Clicking a State jerks during the zoom.** From a fresh landing on the national map, click any State, e.g. Telangana. The map starts zooming to the State, stalls visibly partway through, then completes. *Required:* the zoom to the selected State runs smoothly from start to finish, with no visible pause or stutter.

**MAP-02: Clicking a selected area doesn't deselect it.** Clicking a selected district or block again opens its info card. There is no way to remove it from the map.
*Retest 2026-11-04:* fixed as requested, apart from the profile behaviour moved to PRF-01. Clicking a selected unit pins a card (× close) with View Profile, Remove Selection and Add to Analysis, and doesn't open the profile. Remove Selection clears the highlight, closes the card and updates the District box and chip counts at once, with no indicator and no map move, including for the last pick. State chips sit under Select State(s) with counts ("Telangana · 1 district ×"); × removes the State and its picks with no indicator and no move, shows the toast "Removed Maharashtra and 1 district. Undo", and Undo restores both; removing the last State returns to the India view. In one of two tries the map moved about 0.4 s after × following an Undo; recheck before reporting.
*Ruling 2026-11-04:* clicking an unselected unit selects it **without** pinning a card (as dev does). A card on every pick would have to be closed before each next pick and would cover the map; the hover tooltip already shows the values. MAP-03 row 4 is amended to match.

**MAP-03: Map re-zooms on every selection change.** Each click re-fits the view, so the user loses the area they were working in.
*Retest 2026-11-02 (each action started from a fixed view, so every move was caught):* every map click that adds or removes a pick, every tick or untick in the State, District and Block dropdowns, and every tab click re-fits the map at once to the active tab's picks, at the finest level picked (down to zoom 11.4 for a single block). Each re-fit shows the “Loading Data…” overlay for 2–5 s. Closing a dropdown never moves the map. Tabs with no picks fall back inconsistently: Telangana's empty tab fitted Telangana, Andhra Pradesh's fitted both selected States. Switching District → Block also re-fits to the selected States. Clicking a State with nothing selected zooms to it and shows its districts; block outlines appear only inside selected districts.
*Principle:* actions on the map never move the map, except selecting a State. Navigation in the dropdowns may move it. The pointer is on the map during map actions, so a view change puts a different unit under the next click (the Maharashtra misclick in MAP-02); during dropdown actions it is on the panel.
*Target behaviour (agreed 2026-11-02):*

| # | Action | Target behaviour |
| --- | --- | --- |
| | **On the map** | |
| 1 | Hover a unit | Show the tooltip. The map doesn't move. |
| 2 | Click a State, nothing selected | Select it and zoom to the whole State with its districts. |
| 3 | Click another State while one is already selected | Select it and zoom to the whole new State. *(Proposed; dev currently doesn't move.)* |
| 4 | Click an unselected district or block | Select it. No card. The map doesn't move. *(Amended 2026-11-04; was “pin its card”.)* |
| 5 | Click a selected district or block | Pin its card. The map doesn't move. |
| 6 | Remove Selection on the card, including the last pick | Remove the pick with no overlay. The map doesn't move. |
| 7 | × on a State chip | Remove the State and its picks with no overlay. The map doesn't move. If it was the last State, return to the India view. |
| | **State dropdown** | |
| 8 | Open | The map doesn't move. |
| 9 | Tick or untick a State while it's open | The map doesn't move. |
| 10 | Close after a change | Fit once to all selected States. If none are left, return to the India view. |
| 11 | Close with no change | The map doesn't move. |
| | **District dropdown and Block dropdown** | |
| 12 | Open | Fit the whole unit of the tab it opens on. |
| 13 | Click a State tab | Fit the whole State. |
| 14 | Click a district tab (Block dropdown) | Fit the whole district. |
| 15 | Pick or unpick while it's open | The map doesn't move. |
| 16 | Close after a change | Fit once to all picks across every State. |
| 17 | Close with no change | The map doesn't move. |
| | **Mode switch** | |
| 18 | Switch between District and Block | The map doesn't move. *(Proposed; not yet covered by any write-up.)* |

Rows 6 and 7 were sent in the MAP-02 follow-up. The deliberate asymmetry: unpicking in a dropdown and closing re-fits the view, but removing a pick from the map card does not. Rows 3 and 18 are proposals awaiting confirmation.

**MAP-04: The full selection is visible nowhere.** The closed District/Block button shows only the picks for the State on the active tab. The map zooms to those picks only. The full set appears only in the toast.

**MAP-05: Dropdown ticks freeze the page.** Each tick freezes the page for 0.35–0.54 s, with data back about 0.55 s after the click. These timings come from software rendering, so treat them as approximate.
*Withdrawn 2026-11-04:* a profile shows the time is map drawing, which the harness's software rendering inflates; on real hardware ticks feel instant. The Ranking Table switch (1.8 s in the harness, almost all tearing down the map) was dropped for the same reason.

**MAP-06: Escape doesn't close dropdowns.** Pressing Escape leaves the State, District and Block dropdowns open.

## Resilience Profile

**PRF-01: The Resilience Profile doesn't consistently show the unit the user is working on.** Tested 2026-11-04. The profile updates when the selection moves to another State, but later picks in the same State don't change it (select Nirmal, then Medak: it still shows Nirmal). After a dropdown pick it showed “Telangana” under “District climate profile”. A State's profile is always headed “District climate profile” with “Position within Telangana: Not available”, although the hover card already gives the State's “Rank in India”. District ranks have no denominator (“15”). Clicking a State chip's name switches the profile to that State, but the panel stays closed with no sign anything changed, and once the State has a pick the chip no longer reaches its profile, so a picked State's own profile can't be opened.
*Resolution (written up):* one rule everywhere: the profile shows the unit the user last acted on, at any level and from any control.
- Acting on a unit: selecting a State, district or block (map or dropdown), View Profile on its card, clicking a State chip's name, or clicking a parent link in the profile header.
- View Profile, a chip name and a parent link open the panel. Selecting a unit updates the profile without opening the panel; the Resilience Profile tab then pulses once (about 1 s, no motion when the user's system asks for reduced motion) and shows the unit's name (“Resilience Profile · Medak”), so the user knows it changed and what will open.
- Removing the profile's unit switches it to the most recent remaining selection; if none remain the panel closes.
- Headings name the level (State / District / Block climate profile). Ranks are within the parent with a denominator: State “Position within India: 5 of N” from State averages (the hover card's rank), district “Position within Telangana: 15 of 33”, block “Position within Nirmal: n of N”.
- The header shows the unit's parents as links (“Telangana › Nirmal”), each opening its profile.

## Colour scale (Legend Settings)

These five issues cover the pencil's Legend Settings: Map View Mode (National / Selection-based) × Legend Mode (Automatic / User Defined). They were tested on 2026-10-26.

**LEG-01: Change from baseline mode is broken.** The map paints all of India in the lowest band, while the legend and hover card show absolute values. For example, Telangana's Hot Days reads 312.58 in both modes.
*Resolution (written up):* five equal bands, symmetric about zero, with zero inside the middle band: −X, −0.6X, −0.2X, +0.2X, +0.6X, +X. Colours run blue → grey → red, and the hover card leads with the change. User Defined edits values in mirrored pairs.

**LEG-02: Selection-based covers only the selected States.** The rest of India turns grey, and areas in the selected States that fall outside the range are blanked. In one test, 2 picks in Telangana left 25 of 31 districts blank. With no selection the whole map goes grey, and the legend and pencil disappear.
*Resolution (written up):* fit the scale from the lowest to the highest pick and apply it to all of India. Areas outside the range get no colour, but their hover card still shows the value. The mode is greyed out below 2 picks and falls back to National, remembering the choice, if picks drop below 2. Add (i) help buttons, with text supplied.

**LEG-03: User Defined legend misbehaves.** Typed out-of-order values are silently clamped to their neighbour. The arrow keys push neighbours into equal values, and an equal value makes a band disappear from the map. Values outside the national limits are ignored without a message. Labels for close values overlap, and the next knob covers the edit pencil. There is no Apply button, and dragged values aren't rounded (e.g. 95.59).
*Resolution (written up):* an editor with Apply / Cancel / Reset. One rule for every way of editing: values may pass each other and are re-sorted, with no clamping. No equal values. Ends locked to the automatic national limits, with an error message for out-of-range typing. Labels never overlap, and values are remembered per metric.

**LEG-04: Automatic scale ends are set by impossible values.** The automatic minimums include Tropical Nights −6.49 days, Hot Days −0.1 days and Annual Max Temperature −0.2 °C, while State means start at 22.35 °C. Almost all of India lands in the top band for Annual Max Temperature. The range comes from `GET /api/api/metric-ranges/{metric}`, one min/max per metric across all scenarios and periods.
*Before writing up:* find where those values come from by comparing against the district and block values in `processed_optimised`. Once LEG-03's lock is in place, these ends become hard limits, so this needs fixing first.

**LEG-05: “No colour” looks the same as “no data”.** Out-of-range areas are painted `#fafaf8`, the same near-white used for missing data. For now only the hover card tells them apart.

## Map labels and rendering

These two issues come from screenshots at the India, Telangana district and Warangal block views, taken on 2026-10-26.

**LBL-01: Map labels are hard to read, wrongly ranked and colliding.** State names almost vanish on dark red fills, while district names look like stickers with heavy white outlines. Parent names (“Telangana”, “Warangal”) are smaller than the areas inside them and sit among their names. At the India view, Delhi, Chandigarh, Goa, Puducherry, Sikkim and Lakshadweep labels spill over neighbours. Labels sit off-centre or outside their area (Bhadradri Kothagudem, Kerala) and wrap at odd places (“Jammu &” / “Kashmir”). Labels slide under the legend card (Parvathagiri). Selected areas' labels look like all the others.
*Resolution (sent; amended 2026-11-02):* one label system for all three levels. Text `#1f2933` with a 1.5 px white outline at 85% opacity, every label at 100% opacity. Unselected areas Regular, selected areas Bold. State names always uppercase with 0.1 em letter-spacing, at every zoom and whether or not anything is selected; district and block names always mixed case. Parent names (State names in the district view, district names in the block view) in the same `#1f2933` and halo, one size larger, shown only outside the selected area. Each label placed at its area's pole of inaccessibility (`polylabel`). Wrap width about 10 ems. Larger areas win collisions (`symbol-sort-key`), and small areas get labels on zoom. Map `padding` reserved for the legend, zoom buttons and panel toggle.
*Amendment 2026-11-02:* the vendor's local-build video (30 Oct, Hot Days, Rajasthan selected) showed two flaws in the 2026-10-26 spec. The 75% opacity for unselected labels also fades the halo in MapLibre, which turns pink over red fills and leaves the text muddy. The mid-grey parent labels are about as light as the red fills, so only the outline shows (“MADHYA PRADESH”). Both were dropped as above. Uppercase State names at the India view is a new choice (the 2026-10-26 spec had them in mixed case there), and parent district names in the block view changed from uppercase to mixed case. The same video showed implementation faults that were sent with the amendment: State names turned uppercase only after a State was selected; “RAJASTHAN” was drawn among Rajasthan's district names; “Jodhpur Gramin”, “Gangapurcity” and “Shahpura” were drawn almost transparent (possibly a second label layer underneath). Wrapping and collision rules weren't in that build yet (Dadra and Nagar Haveli and Daman and Diu still on three lines; Delhi, Chandigarh and Goa still labelled).

**RND-01: The dimmed area has a straight seam.** In the Telangana view, the dimming over neighbouring States changes brightness along a vertical line that follows no border.
*Resolution (sent):* draw the dimming as one layer, with the selected State cut out of an all-India polygon. Its only edge is then the State border.

## Ranking Table

**RNK-01: Positions and headers are wrong for multi-State selections.** With districts picked across States, the headers read “Position in State (33)” and “Position in District (588)”. Neither count matches the rows shown. Block ranks look State-wide rather than within each district. Found on 2026-10-24.
*Resolution (requested):* rank blocks within their own district, and districts within their State. Each cell names its group (e.g. “6 of 26 in Andhra Pradesh”, “1 of 11 in Warangal”), and the header is just “Rank”. Rows are grouped by State, and by district for blocks, ordered by rank within each group.
*Retested 2026-10-30: fixed.* Same steps (Telangana + Andhra Pradesh; Warangal, Guntur; blocks Chennaraopet, Duggondi, Chebrole, Duggirala; Hot Days, Business as usual, Mid-century, Mean). Block ranks now read 1 of 11, 10 of 11, 6 of 17 and 10 of 17, as expected. District ranks read 11 of 33 in Telangana and 6 of 26 in Andhra Pradesh. The header is “Rank”, with State and district group rows. The API now returns `rank_in_group` / `total_in_group`. Not covered: ordering with several districts in one State, other metrics, Change from baseline mode, and more than two States.

**RNK-02: Ranking Table layout at desktop width (unconfirmed).** Seen only in headless screenshots at 1440 × 900 on 2026-10-30. The last column, “Level of Change”, is cut off at the table's right edge. In Block view it is almost fully off-screen, because of the extra Block Name column. Above the table, the disabled “Add to Analysis” button wraps its text onto two lines that spill out of the box.
*Before writing up:* confirm both in a real browser, and check whether the table scrolls sideways. If it scrolls, the cut-off column is a polish issue; if it doesn't, the column can't be read at all and becomes Major. The text overflow may be a headless font substitution. Ask the vendor separately why the button is disabled there.

## Next: write-ups and untested areas

Seven issues still need write-ups, and the resolutions for two written-up issues aren't saved here yet.

- [ ] Paste the 2026-10-24 resolution text for MAP-01 and MAP-02 into this log
- [ ] Write up MAP-03, MAP-04, MAP-05 and MAP-06
- [ ] Trace where the LEG-04 automatic ends come from (read-only check against `processed_optimised`), then write it up
- [ ] Write up LEG-05
- [ ] Confirm RNK-02 in a real browser (horizontal scroll, button text), then write it up
- [ ] Confirm with the vendor that Change mode limits are −X to +X with X taken nationally, not from the areas on screen (affects LEG-01)
- [ ] Retest a Block-mode oddity seen once: with 6 districts picked, picking 1 block gave Spsr Nellore's block range. A clean rerun didn't repeat it.

**Not yet tested on this build:** Save Analysis, Search Geography, blocks across States picked on the map, phone-sized screens, User Defined combined with Selection-based, and ArrowDown on the legend knobs.

## Earlier rounds (not re-checked on this build)

These 15 issues come from QA rounds in July and September 2026. None is recorded as sent in the QA notes, and some may already be fixed or replaced by the new build. Retest each one before sending. The Ranking Table HTTP 500 from July was confirmed fixed on 2026-09-14 and isn't listed.

| ID | Issue | Severity | Status | Found on | Source |
| --- | --- | --- | --- | --- | --- |
| E-01 | Trend and scenario-comparison APIs return HTTP 500 (M5) | Major | Written up | 2026-09-14 | `qa/reports/CURRENT_UX_FLOW.md` |
| E-02 | Composite colour scale refitted per State and per scenario/period, so the warming signal is lost | Major | Found | 2026-09-14 | `qa/reports/CURRENT_UX_FLOW.md` |
| E-03 | API can't serve a national composite view (State is required) | Major | Found | 2026-09-14 | `qa/reports/CURRENT_UX_FLOW.md` |
| E-04 | Ranking Table ranks only the picked districts (“18 of 1”) | Major | Found | 2026-09-14 | `qa/reports/CURRENT_UX_FLOW.md` |
| E-05 | Upload accepts out-of-range, non-numeric and out-of-India coordinates (M7) | Major | Written up | 2026-07-09 | `qa/reports/VENDOR_REPORT.md` |
| E-06 | Formula text (`=cmd…`) stored verbatim in site names; no live sink found (N23) | Minor | Written up | 2026-07-09 | `qa/reports/VENDOR_REPORT.md` |
| E-07 | Shapefile upload drops the custom site names (N24) | Minor | Written up | 2026-07-09 | `qa/reports/VENDOR_REPORT.md` |
| E-08 | Site outside the pilot State silently dropped from the Compare Portfolio report (N25) | Major | Written up | 2026-07-09 | `qa/reports/VENDOR_REPORT.md` |
| E-09 | Same coordinate with a different name gives two portfolio rows (C4) | Major | Written up | 2026-07-09 | `qa/reports/us-crossflow-add-to-analysis.md` |
| E-10 | Portfolio is cleared when switching between Administrative and Coordinate modes (B4; ask the product owner if intended) | Major | Written up | 2026-07-09 | `qa/reports/us-crossflow-add-to-analysis.md` |
| E-11 | Duplicate upload (same coordinate and name) removed with no message (C3) | Minor | Written up | 2026-07-09 | `qa/reports/us-crossflow-add-to-analysis.md` |
| E-12 | Count banner says “district(s)” for uploaded coordinate sites | Minor | Written up | 2026-07-09 | `qa/reports/us-crossflow-add-to-analysis.md` |
| E-13 | A dropdown pick makes the map unclickable outside the selected district, so the result depends on order (6 vs 3) | Major | Written up | 2026-07-11 | `qa/reports/us-map-interactivity.md` |
| E-14 | Accessibility: missing image alt text, low colour contrast, unlabelled sidebar toggle | Major | Found | 2026-07 | `qa/reports/SUMMARY.md` |
| E-15 | MapLibre style error on the boundary outline's line width, logged 152 times | Minor | Found | 2026-07-11 | `qa/reports/us-map-interactivity.md` |
