# IRT web tool video tutorials

A series of short guided walkthroughs for new users of the India Resilience Tool
web app (`dev.resilience.org.in`). The QA harness plays each video
by driving the real app from a script file. A text-to-speech voice reads the
narration, segment by segment, and the browser actions are timed to that audio.
When the app changes, re-run the script instead of re-recording by hand.

Status: **scripts approved (CHG-1122)**. The recorder (CHG-1123) and
the pilot render of video 1 (CHG-1124) are not built yet.

## The series

| # | Folder | Title | Target length |
|---|---|---|---|
| 1 | `01_first_three_minutes/` | Your first three minutes | 2.5 min |
| 2 | `02_district_profile/` | How exposed is my district? | 3 min |
| 3 | `03_choosing_filters/` | Choosing what to look at | 3.5 min |
| 4 | `04_compare_and_save/` | Compare places and save your work | 4 min |
| 5 | `05_your_own_sites/` | Analyse your own sites | 3 min |
| 6 | `06_ranking_table/` | Where do my districts rank? | 2 min |
| 7 | `07_legend_settings/` | Reading the legend | 2 min |

Share/Download and Curated Data Sets are left out until the defects in
`qa/reports/us-share-feature.md` and `qa/reports/us-curated-datasets-flow.md`
are fixed.

## Decisions (user, 2026-12-10)

- Target: `dev.resilience.org.in` with the shared QA login (`qa/.auth/storageState.json`).
- Narration in English only for now.
- Intro cards are wanted if they look good. Each script has an `intro_card`
  block. Outro cards are optional.
- Video 6 leaves the meaning of "Change Percentile" / "Level of Change"
  unexplained, and no vendor defect is raised for now (the values follow the
  within-State rank of the projected value, not of the change).
- Video 4 leaves its saved analysis ("Karnataka heat check") on the shared
  login; there's no teardown.
- Video 7 shows both sides of Selection-based: the "needs 2 or more" note, then the
  stretched scale with three districts selected.
- Plain wording for scenarios, sector bundles and the model mean was accepted as drafted.

## Conventions for every video

- **Same worked example throughout:** Karnataka, with Bengaluru Urban, Mysuru
  and Dharwad. Video 5 uses its own demo sites (`assets/demo_sites.csv`).
- **Plain words only, on screen and in the voice:** "Business as usual" and
  "Pessimistic", never the scenario codes. Metrics are named as the app names
  them.
- **Every take starts from the same state:** a fresh page load, the Quick
  Guide skipped, the feedback pop-up ("How was your experience?") dismissed
  whenever it appears, and an untimed warm-up pass so map tiles are cached.
- **Narration pace:** about 140 words a minute. Each segment holds for at least
  the length of its audio plus `hold` seconds.
- **Numbers spoken in narration** were read off the live app on 2026-12-10
  (runs `qa/runs/2026-12-10T09-5*_video-tour-*` and `...T10-25-27-469Z_video-tour-5`).
  Every segment that speaks a number has an `expect` check, so a take fails if
  the app shows something different, rather than the voice reading a stale
  figure.

## Script format (`script.yaml`)

```yaml
id: 01_first_three_minutes
title: Your first three minutes
intro_card: { title: ..., subtitle: ... }
setup: [ ...actions run before recording starts... ]
segments:
  - id: s01
    narration: >-        # read by TTS; also becomes the subtitle text
      ...
    actions:              # run while the narration plays, in order
      - { do: click, target: { role: button, name: "Add to Analysis" } }
    spotlight: { text: "Spatial Panel" }   # optional outline drawn on screen
    expect: [ "3 districts added to your portfolio." ]   # visible text after the actions
    hold: 1.0             # extra seconds after the audio ends
review_notes: [ ...open questions for the reviewer... ]
```

**Actions:** `click`, `hover`, `type` (typed at human speed), `select` (open a
dropdown and pick an option), `scroll`, `wait`, `zoom_in` (a zoom applied after
recording, on the 2× capture), `dismiss_overlays`.

**Targets:** `{ role, name }` (accessible role and name), `{ label }` (aria-label),
`{ text }` (visible text, exact), `{ placeholder }`, or `{ map: "<place>" }`
(click or hover the named polygon, which needs WebGL in a headed browser).
