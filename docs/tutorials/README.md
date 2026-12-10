# IRT web tool video tutorials

A series of short guided walkthroughs for new users of the India Resilience Tool
web app (`dev.resilience.org.in`). The QA harness plays each video
by driving the real app from a script file. A text-to-speech voice reads the
narration, segment by segment, and the browser actions are timed to that audio.
When the app changes, re-run the script instead of re-recording by hand.

Status (2026-12-10): scripts approved (CHG-1122), rewritten in beats (CHG-1125), and rewritten
again as a duet in all eight videos (CHG-1130). The recorder is built (CHG-1123). The final voices
wait for two recorded speakers (CHG-1131, `voice_recording/`). Until then, renders use edge-tts
voices as drafts. None is approved to publish yet.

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
| 8 | `08_key_terms/` | Key terms (two voices: a learner asks, the narrator answers) | 3 min |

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
- CHG-1125 (2026-12-10): beats replace one-highlight segments; narration rewritten for speech;
  terms defined at first use, plus a separate Key terms video (08).
- CHG-1130 (2026-12-10): **duet in all eight videos.** An inquisitive learner asks what a new
  user would ask; a patient teacher explains and does the clicks.
- Voices (2026-12-10): edge-tts was judged too flat. Qwen3-TTS (local, GPU) is expressive, but
  voices *described* as Indian came out American, both to the reviewer's ear and on the accent
  check. Cloning from a real Indian speaker keeps the accent (test: 2/2 lines classified
  "indian"). Decision: clone two consenting South Indian speakers (teacher, learner) using
  the `voice_recording/` pack. Every voice sample is accent-checked
  (`qa/harness/tutorial_accent_check.py`) before it goes to a reviewer.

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

## Rendering a video

Three steps, run from the repo root. The first writes a run folder under
`qa/runs/` (gitignored); the other two write into it.

```bash
# 1. Capture: plays the script in the browser and saves a 2x screenshot of every settled state.
#    Uses the saved QA session; never run two harness scripts at once (tokens rotate).
QA_SOFTWARE_GL=1 node qa/harness/tutorial-recorder.mjs docs/tutorials/01_first_three_minutes/script.yaml
#    -> qa/runs/<stamp>_tutorial-01_first_three_minutes/capture.json + shots/
#    A failed expect check stops the take (add --keep-going to collect every failure).

# 2. Narration: voices each segment (sends the narration text to Microsoft's edge-tts service).
export PATH=$PWD/qa/.venv-video/ffbin:$PATH
python3 qa/harness/tutorial_tts.py docs/tutorials/01_first_three_minutes/script.yaml --out qa/runs/<run>/audio

# 3. Compose: builds the frames, lays the narration on one track, encodes H.264 + AAC with soft subtitles.
python3 qa/harness/tutorial_compose.py qa/runs/<run> --audio-dir qa/runs/<run>/audio
#    -> <run>/01_first_three_minutes.mp4, subtitles.srt, timeline.json, narration.wav
#    Add --burn-subtitles to draw the captions into the picture.
```

Without `--audio-dir`, step 3 estimates narration at 140 words a minute. Without a full
ffmpeg, it writes a silent VP8 WebM draft using Playwright's bundled ffmpeg.

**Why screenshots, not screen recording:** the WSL browser draws the WebGL map on the
CPU (SwiftShader/llvmpipe, measured at 1–7 fps headless and headed), too choppy for live
capture. The compositor animates the pointer, ripples, highlights, zooms and crossfades
over sharp settled states instead. Map motion becomes a short crossfade.

**Voices:** edge-tts is the draft voice. The final voices will be Qwen3-TTS clones of the two
recorded speakers, run locally on the GPU from `qa/.venv-tts` (PyTorch with CUDA, `qwen-tts`,
`speechbrain`; about 0.25× real time, so a 3-minute video takes about 12–15 minutes). Check
accents with `qa/.venv-tts/bin/python qa/harness/tutorial_accent_check.py <wav>...`. Wiring
Qwen cloning into `tutorial_tts.py` is the next step once recordings exist.

**One-time setup:**
- `uv tool install edge-tts` (voice: `en-IN-NeerjaNeural` by default; `--voice en-IN-PrabhatNeural` for a male voice)
- `uv venv qa/.venv-video && uv pip install --python qa/.venv-video/bin/python imageio-ffmpeg`, then
  symlink its binary to `qa/.venv-video/ffbin/ffmpeg`. Keep it out of `bin/`, so that venv's
  Python doesn't shadow the system one (PyYAML).

**Timing knobs** (`tutorial_compose.py` constants): `LEAD` (quiet before each segment's
voice), `MOVE_S` (pointer travel), `XFADE_S` (crossfades), `INTRO_S` (intro card).

## Script format (`script.yaml`)

Since CHG-1125, each segment is a list of **beats**. A beat is about one spoken
sentence, with its own highlight, actions and checks. Each beat is voiced and timed on
its own, so a highlight changes exactly when the voice reaches the thing it names.

```yaml
id: 01_first_three_minutes
title: Your first three minutes
voices: { narrator: en-IN-NeerjaNeural, learner: en-IN-PrabhatNeural }   # optional
intro_card: { title: ..., subtitle: ... }
setup: [ ...actions run before the first beat... ]
segments:
  - id: s03
    zoom: { target: { css: ".dashboard-map-legend" }, scale: 2.2 }   # optional, holds for the whole segment
    beats:
      - say: "Right now, the measure is Hot Days."      # spoken by TTS
        caption: "..."                                   # optional subtitle text (digits, symbols)
        voice: learner                                   # optional role from `voices`
        spotlight: { text: "Hot Days (days)" }           # optional outline for this beat
        spotlight_after: true                            # resolve the outline after the actions
        actions: [ { do: click, target: { label: "Zoom in" } } ]
        act_after: 1.2                                   # seconds into the beat before actions start (default 0.2)
        expect: [ "Hot Days (days)" ]                    # visible text after the actions
        drift: true                                      # gentle 3% zoom on a beat with no actions
        hold: 0.25                                       # extra pause after the voice
review_notes: [ ...open questions for the reviewer... ]
```

**Writing for the voice:** keep to one idea per beat and short sentences. Use commas
where a pause should fall. Avoid colons and dashes. Spell numbers and units the way
they should be spoken ("twenty forty to twenty sixty", "thirty degrees Celsius") and
put the written form in `caption`. Define a term the first time a video uses it.

**Actions:** `goto`, `click` (add `optional: true` to skip a missing target), `hover`,
`type` (typed at human speed), `clear`, `select`, `select_many`, `open_list`,
`close_list`, `open_right_panel` (opens the results panel and picks a tab), `scroll`,
`press`, `upload` (a hidden file input can be targeted by `css`), `wait` (holds the picture),
`zoom_in` (applied after recording, on the 2× capture), `dismiss_overlays`. Any action can
carry `unless_visible: <text>` or `if_visible: <text>` to act only when that text is or isn't on
screen (for toggles such as the legend gear).

**Targets:** `{ role, name }` (accessible role and name), `{ label }` (aria-label; a list
means whichever is present, for toggles that rename themselves), `{ text }` (visible
text, exact), `{ contains }` (text inside a longer line), `{ placeholder }`,
`{ label_text }` (form label), `{ css }`, or `{ map: "<place>" }` (a point placed via the
app's `window.__debugMap`; places are in the recorder's gazetteer, or give `lnglat`).
Modifiers: `grow: true` outlines the enclosing panel (`grow: tall` for a full-height
sidebar), `parent: N` takes the Nth ancestor's box, and `expand: [top, right, bottom, left]`
pads the box in CSS pixels.
