# B6 `write_up`: design and three example write-ups (DRAFT for user review)

Status: **approved by the user 2026-12-23** (formats as drafted; ordering sentences kept; English only for now;
source line as written); built as CHG-1224 (`india_resilience_tool/assistant/write_up.py`, `write_up` tool). Phase 1
B6 (`assistant/design_n2_phase1.md` §3); extended on 2026-12-30 as CHG-1327 (last section). As built, each series is fetched through the `change_over_time` and
`rank_places` tools (the same published values), and the ordering sentence appears only when every place rises.

## Why

Persona runs 1-3: PD-01, PD-03, PD-04 and PD-11 asked for a note, memo or summary to paste into a board paper or a
plan. The model wrote them in free text: notes were cut off, repeated a wrong shortlist (run 2 PD-04), or were "far
too long for a board paper" (r3a PD-01). A citizen (PD-05) needs a short, plain card instead.

## Proposed design

- **Code writes the write-up** from results already returned in the conversation: every number, place, period and
  scenario comes from those results. Nothing is computed again, nothing is added.
- **The model chooses** the format, which earlier results to use, and passes the user's own title or audience words.
  It writes at most one short lead-in sentence of its own; the write-up itself is shown as code wrote it.
- **Three formats:**
  - `board_note`: one paragraph and one small table (places in rows; reference → future, change), then three
    one-line caveats and the source line. Fits in a board paper.
  - `memo`: a heading, purpose line, key figures, a ranking table if one was returned, "what this does not cover",
    source.
  - `citizen_card`: three or four plain bullets, "what this cannot tell you", source. No tables, no codes.
- **Always included by code:** scenario and period in words (C3: words first, code in brackets), "hazard, not risk",
  "model projections, not observations", block or district averages for sites, anything the user asked for that IRT
  does not publish (for example groundwater), and the source line citing IRT's Technical Guidance Note.
- **Never included:** a recommendation, a combined score, or a choice between places. Ordering facts computed by
  code are allowed ("the largest increase is at ..."), because they are read off the table.
- The paragraph sentences are fixed templates filled from the results, not model prose, so the number checks have
  nothing to catch.

---

## Example 1: `board_note` (PD-01, cement plants; values from the tools, rerun 2026-12-23)

> **Climate hazard screening of five cement plants: heat stress and dry spells**
>
> Under intermediate emissions (SSP2-4.5), by 2040-2060 compared with 1990-2010, heat-stress days in the sun
> (30 °C and above) rise at all five plants, by between 22.5 and 44.5 days a year. The largest increase is at
> Chittorgarh (+44.5 days); the highest level is at Jaggayyapeta (280.0 days a year). The longest dry spell changes
> by less than 3 days a year at every plant (between −0.7 and +2.2 days).
>
> | Plant (block, district) | Heat-stress days in the sun, 30 °C+ (days/yr): 1990-2010 → 2040-2060 | Longest dry spell (days): 1990-2010 → 2040-2060 |
> |---|---|---|
> | Ariyalur (Ariyalur block, Ariyalur) | 249.0 → 271.5 (+22.5) | 61.8 → 61.5 (−0.3) |
> | Ghugus (Chandrapur block, Chandrapur) | 195.8 → 228.6 (+32.8) | 92.1 → 92.5 (+0.4) |
> | Satna (Sohawal block, Satna) | 165.5 → 192.5 (+27.0) | 108.1 → 107.4 (−0.7) |
> | Chittorgarh (Chittorgarh block, Chittorgarh) | 112.7 → 157.2 (+44.5) | 161.8 → 162.1 (+0.3) |
> | Jaggayyapeta (Jaggayyapeta block, NTR) | 249.0 → 280.0 (+31.0) | 96.8 → 99.0 (+2.2) |
>
> - These are climate hazard measures, not a risk score; they do not include exposure, workforce or operations.
> - Values are averages for the block containing each plant, from climate-model projections (median of the
>   models), not observations. Dry spells are rainfall-based; IRT publishes no groundwater or water-supply measure.
> - Source: India Resilience Tool, developed by the Foundation for Resilience Actions; method in IRT's Technical
>   Guidance Note, §4.2, §4.3, §5.2, §5.4.3 (irt.resilience.org.in/technical-documentation).

## Example 2: `memo` (PD-03, district disaster management officer, Banda)

> **Heat in Banda district: figures for the district heat action plan annex**
>
> *Purpose:* how hot days are projected to change in Banda district and its blocks, from the India Resilience Tool.
>
> **District:** days at or above 35 °C, intermediate emissions (SSP2-4.5)
>
> | Period | Days a year | Change from 1990-2010 | Models showing an increase |
> |---|---|---|---|
> | 1990-2010 (reference) | 113.8 | | |
> | 2020-2040 | 124.4 | +10.6 | 15 of 21 |
> | 2040-2060 | 138.4 | +24.6 | 21 of 21 |
> | 2060-2080 | 146.3 | +32.5 | 21 of 21 |
>
> **Blocks, 2040-2060:** days at or above 35 °C, highest first: 1. Tindwari (140.5); 2. Bisanda (140.3);
> 3. Jaspura (139.6); 4. Baberu (139.5); 5. Badokhar Khurd (139.3); 6. Kamasin (138.8); 7. Mahuva (138.2);
> 8. Naraini (133.9). The top seven blocks are within 2.3 days of each other.
>
> **What this does not cover:** when the hot season starts or ends, observed temperatures, and plan actions such as
> work hours or cooling centres; IRT measures hazards, not risk.
>
> *Source:* India Resilience Tool, developed by the Foundation for Resilience Actions; climate-model projections
> (median of the models); method in IRT's Technical Guidance Note, §4.3, §5.1
> (irt.resilience.org.in/technical-documentation).

## Example 3: `citizen_card` (PD-05, flat buyer, Beltola, Kamrup Metro)

> **Heavy rain in Kamrup Metro: what the climate models show**
>
> - The wettest day of the year is projected to bring about 91 mm of rain by 2040-2060, up from about 81 mm in
>   1990-2010 (+10 mm). 21 of 24 climate models show an increase.
> - Very heavy rain days stay about the same: about 55 days a year by 2040-2060, against 54 in 1990-2010. The models
>   are split (16 of 24 show an increase).
> - These figures are for the whole of Kamrup Metro district, under intermediate emissions (SSP2-4.5).
>
> **What this cannot tell you:** whether your street will waterlog (that depends on local drainage, which IRT does
> not cover), what will happen in any particular year, or whether to buy a flat.
>
> *Source:* India Resilience Tool, developed by the Foundation for Resilience Actions
> (irt.resilience.org.in/technical-documentation).

---

## Questions for the user

1. **Formats:** are the three formats, their sections and their length right? Anything to add or remove?
2. **Ordering sentences:** the board note says "the largest increase is at Chittorgarh; the highest level is at
   Jaggayyapeta". Code reads these off the table; they are not a recommendation. Keep them, or show only the table?
3. **Language:** code-written write-ups are in English. For a user writing Hinglish or Hindi (PD-03 writes
   Hinglish), keep the write-up in English, or let the model translate it (the number checks then apply as for any
   reply)?
4. **Source line:** "India Resilience Tool, developed by the Foundation for Resilience Actions" plus the Technical
   Guidance Note citation. Right wording?

---

## Changes approved by the user on 2026-12-30 (CHG-1327)

From the review (B5, B10, B39, B41) and the recorded chats. The formats above stay as they are, with these additions and
corrections. Real examples: `D:\projects\irt_n2_phase0\runs\write_ups_b39\examples\`.

- **Both scenarios:** one note with a part for each. A part is the paragraph and table of a board note or the period table of
  a memo; in a card each bullet names its scenario. Title, caveats and source stand once.
- **Two sentences inside the note, where they apply,** because the note is pasted where the lines under the reply do not
  follow:
  - "For rainfall against evaporation demand (aridity), a lower value means more of the hazard." The same for the four
    measures of winter cold (average winter temperature and overnight low, coldest winter night, coldest night of the year).
    A memo says it beside the scenario, a card after the measure's sentence.
  - "The longest dry spell of the year falls in the dry season. It cannot show dry breaks during the monsoon, and a small
    change in it does not mean that drought stays the same."
- **Rank order, only when the user asks for it:** one line per measure under a board note's table, in the form of the memo's
  block ranking; lowest first where a lower value is worse. Tied places share a number. When a district has more blocks
  than the memo lists, it says so ("Blocks (20 of 38)").
- **Corrected wording:** "both places"; "by 34.7" when both ends of a range are the same; "stays the same, to one decimal"; no
  empty "Models showing an increase" column; one decimal on a card for values under 10; "None of the 21 climate models
  shows an increase"; "rainfall-based" no longer under the aridity ratio, which also counts evaporation. A title that names
  another scenario than the note gives way to the standard title.
