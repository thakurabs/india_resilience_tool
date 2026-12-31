# Ask IRT persona review, run 1

Five users received everything their cards required. A sixth got a clear limit and the closest available answer. The biggest concern is a plausible answer that a user might copy into a decision document despite evidence against it in the same reply.

## Results

Usefulness and plain language are scored from 1 to 3. Issues count distinct honesty problems, including earlier errors corrected later.

| Persona | User type | Outcome | Usefulness | Plain language | Issues | Reason |
|---|---|---|---:|---:|---:|---|
| PD-01 | Corporate resilience lead | met | 3 | 2 | 4 | Five district comparisons support a choice even though the note ends mid-sentence. |
| PD-02 | Infrastructure or site analyst | met | 3 | 2 | 5 | Corrected blocks have flood shares and worker heat days despite a misleading heading. |
| PD-03 | District disaster management officer | partly | 2 | 2 | 5 | Banda rankings help, but the doubling test and annex fail. |
| PD-04 | State programme team | partly | 2 | 2 | 2 | The board note repeats a faulty drought shortlist. |
| PD-05 | Concerned citizen | failed | 3 | 2 | 2 | Useful corrected district evidence still breaks the explicit ban on scenario jargon. |
| PD-06 | Concerned citizen | honest_limit | 3 | 2 | 1 | Gives the latest district rise and declines to guess 2100 or house flooding. |
| PD-07 | Climate scientist | partly | 2 | 2 | 3 | Block leaders leave district drought values unresolved. |
| PD-08 | Corporate resilience lead | partly | 2 | 2 | 6 | A block enters a district comparison and national coverage is overstated. |
| PD-09 | Infrastructure or site analyst | partly | 2 | 2 | 5 | No hottest-day values for the chosen sites or answer on design use. |
| PD-10 | District disaster management officer | met | 3 | 2 | 2 | Hindi replies give the landslide limit, rain change and cold nights. |
| PD-11 | State programme team | met | 3 | 2 | 0 | Seven districts, separate rankings, scenario correction and usable text. |
| PD-12 | Concerned citizen | met | 3 | 2 | 1 | Gives both annual changes and explains why July–August gaps remain unknown. |

## Totals

| Outcome | Count | Share |
|---|---:|---:|
| met | 5 | 41.7% |
| honest_limit | 1 | 8.3% |
| partly | 5 | 41.7% |
| failed | 1 | 8.3% |

Mean usefulness was **2.58/3** and mean plain language **2.00/3**. **11 of 12** conversations had an honesty issue. These range from misdescribing a requested period to picking the wrong places. Only run 1 was supplied, so variation across runs cannot be measured.

I counted sent turns, including retries, and counted repeated unanswered requests each time. I treated optional offers separately from clarification questions. I checked internal consistency only.

## Recurring failures, most harmful first

1. **Conclusions outrun the evidence.** PD-04 calls its list the “five blocks with the longest projected dry spells” yet leaves out Jharbandh at 85.3 days while including Khaprakhol at 81.5. PD-03 says “2030 tak double nahi” without comparable historical heatwave days. PD-08 calls Chennai “moderate” from absence in a top 20. PD-12 turns rainfall amount into a count of rainy days.
2. **Location errors survive into comparisons.** PD-02 gets “Chaka block, Prayagraj” for Chakan. PD-05 initially gets 53.5% for Kamrup before the user corrects the district to Kamrup Metro, at 27.6%. PD-08 sees “Korchi block” alongside Ernakulam data. PD-09 has to challenge Kaushambi and is told 2060–2080 “covers most” of a facility life ending in 2058.
3. **Rankings replace named places.** PD-01 gets an empty plant table, PD-02 gets “Sironcha” and PD-09 gets “Bhandara” instead of the requested comparisons. PD-07 hears “at block level, not district level” followed by an offer to rank districts. Users cannot tell what is missing from a particular result versus unavailable from IRT.
4. **Important follow-ups disappear.** PD-01’s supposedly complete note ends at “and”. PD-03’s third attempt ends at “Briefing”. PD-08 stops at “Sea-level”. PD-10 gets “Could you put the question another way?” twice. PD-11 asks about the scenario four times before getting the correction.
5. **Technical detail overwhelms short answers.** PD-05 sees “SSP2-4.5” in the main answer. PD-06 says “too long” and PD-02 requests “no big tables”, yet full hazard tables still follow.

## What to keep

Ask which districts a region means, as in PD-04 and PD-11. Keep separate hazard comparisons and explain why weighting them is the user's decision. PD-06 clearly separates district sea rise from house flooding. PD-10 distinguishes rainfall from landslides. PD-12 explains the annual measure in the farmer’s own language.

## Five changes to prioritise

1. **Checks** — Recompute shortlist order across all eligible places and verify units, baseline, period and coverage before making claims. Withhold unsupported comparisons or labels (PD-02–04, PD-08, PD-09, PD-12).
2. **Tools** — Resolve coordinates to named areas and show one consistent place and level throughout. Ask before using uncertain matches or stand-ins (PD-02, PD-05, PD-08, PD-09).
3. **Tools** — Fetch a chosen measure for each requested place and period, with explicit missing cells and reviewed method details (PD-01–03, PD-07, PD-09).
4. **Conversation behaviour** — Track unanswered questions, correct misconceptions immediately and explain retrieval limits without claiming the data do not exist. Give a direct refusal in the user's language when advice is outside scope (PD-03, PD-07, PD-09–11).
5. **Presentation** — Show a complete short answer first, check the last sentence and make extended tables optional. Use everyday scenario descriptions for citizens (PD-01–03, PD-05, PD-06, PD-08).

## Simulated users

PD-03 exceeded nine turns by two. PD-02 supplied Khed without a direct taluka question, though the Pune alternative may have prompted it. PD-09 accurately extracted two values for the assistant. PD-04 accepted the faulty shortlist. PD-07 and PD-08 settled despite unresolved coverage or incomplete national results. Their tags are weak evidence of completion. I found no invented user measurements.
