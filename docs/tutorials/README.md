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
| 4 | `04_places_across_states/` | Choosing places across States | 3.5 min |
| 5 | `05_compare_and_save/` | Compare places and save your work | 4 min |
| 6 | `06_your_own_sites/` | Analyse your own sites | 3 min |
| 7 | `07_ranking_table/` | Where do my districts rank? | 2 min |
| 8 | `08_legend_settings/` | Reading the legend | 2 min |
| 9 | `09_key_terms/` | Key terms (two voices: a learner asks, the narrator answers) | 3 min |

Renumbered 2026-12-14 (CHG-1160): video 4 is new (districts and blocks from more than one
State, user request). Notes below dated before 2026-12-14 that say "video 4" to "video 8" mean
today's videos 5 to 9.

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
- Voices and casting (2026-12-11): six consenting speakers recorded (`qa/voices/README.md`).
  Re-recording, longer recordings and blind listening are not possible. A fair audition on
  lines no speaker read showed room noise in the recording is the main difference; Sandra's
  voice is not usable. **Cast: Aditi teaches in all eight videos; Saurabh and Mahendra
  alternate as the learner** (01, 03, 05, 07 Saurabh; 02, 04, 06, 08 Mahendra).
- Casting (2026-12-14): Prathna is the learner in the new video 4; the other videos keep their
  learners (now 01, 03, 06, 08 Saurabh; 02, 05, 07, 09 Mahendra).
- Voice generation (2026-12-11): never time-stretch or pitch-shift a clone (it distorted the
  voices); pick among natural takes instead. Speaker gaps of at least 1 s; music about 12 dB
  under the narration.
- Live build (2026-12-11): the scripts follow the dev build as it is now (Administrative
  Analysis collapsed, scenario and period in the filters, End century, two result tabs with
  Saved Analysis inside My Analysis, no Sector-wise tab).
- Music (2026-12-11): approved cues are listed in `qa/music/README.md` (audio gitignored).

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

# 2. Narration with the cloned voices (local GPU; nothing is uploaded). Teacher = narrator role.
export PATH=$PWD/qa/.venv-video/ffbin:$PATH
R=qa/voices/refs
qa/.venv-tts/bin/python qa/harness/tutorial_tts.py docs/tutorials/01_first_three_minutes/script.yaml \
    --out qa/runs/<run>/audio \
    --clone narrator=$R/aditi_teacher_statements_best.wav \
    --clone learner=$R/saurabh_learner_statements_best.wav,$R/saurabh_learner_questions_best.wav
#    -> <run>/audio/*.wav, durations.json, takes.json (per-sentence checks; flagged lines listed)
#    Without --clone it falls back to edge-tts (sends the text to Microsoft's online service).

# 2b. Visibility audit: flags sections left off-screen, error messages on screen, and highlights or
#     clicks outside the camera's framing. Fix the script and re-capture until it reports 0 findings.
python3 qa/harness/tutorial_audit.py qa/runs/<run> --audio-dir qa/runs/<run>/audio

# 3. Compose: builds the frames, lays the narration on one track, encodes H.264 + AAC with soft subtitles.
python3 qa/harness/tutorial_compose.py qa/runs/<run> --audio-dir qa/runs/<run>/audio \
    --style premium --music qa/music/theme_india_1.wav
#    -> <run>/01_first_three_minutes.mp4, subtitles.srt, timeline.json, narration.wav
#    Add --burn-subtitles to draw the captions into the picture.
#    Premium frames carry the IRT and Resilience Actions logo card at the top right, from
#    docs/tutorials/assets/ (CHG-1165); --no-brand leaves it out.
```

**YouTube upload pack:** `python3 qa/harness/tutorial_youtube_pack.py [--out <folder>]` copies the
finished renders listed in its `VIDEOS` table into one folder per video, with a title, description
(chapters from `timeline.json`), tags, a 1280x720 thumbnail from the intro card and the captions,
plus `README.txt` (YouTube Studio settings). After a re-render, point that video's entry at the new run.

Without `--audio-dir`, step 3 estimates narration at 140 words a minute. Without a full
ffmpeg, it writes a silent VP8 WebM draft using Playwright's bundled ffmpeg.

**Why screenshots, not screen recording:** the WSL browser draws the WebGL map on the
CPU (SwiftShader/llvmpipe, measured at 1–7 fps headless and headed), too choppy for live
capture. The compositor animates the pointer, ripples, highlights, zooms and crossfades
over sharp settled states instead. Map motion becomes a short crossfade. After an option is
chosen from a list, the recorder waits until no data request is in flight and the map has stopped
redrawing (at most 8 s) before the screenshot, so a new metric, period or map mode isn't caught
half-coloured (CHG-1163).

**Voices:** one shared Qwen3-TTS model (1.7B Base, local GPU) clones every speaker from a
reference clip and its exact transcript; there is no per-speaker model, so deleting a speaker's
clips removes the voice. Each line is voiced whole, in four takes, with the model's own settings
and no noise reduction (minimal mode, user choice 2026-12-12; `--standard` restores sentence-by-
sentence takes with light noise reduction). A take must be word for word (Whisper) and, for
yes/no or echo questions, rise at the end; the best is chosen on likeness (ECAPA), predicted
naturalness (UTMOS) and the speaker's own pace. Nothing is stretched. References are single
segments: joining 2-3 segments into one 15-30 s reference was tested on unseen lines and came out
less natural for every speaker (2026-12-12). Reference clips are chosen by `qa/harness/tutorial_ref_search.py` (test several
segments, keep the best; transcripts must not contain digits, which made a clone say an extra
"ten"). `qa/harness/tutorial_voice_audition.py` compares speakers on lines no one read;
`qa/harness/tutorial_asr.py` checks any audio against expected text. A 3-minute video takes about
30–40 minutes of GPU time. Models download once into the Hugging Face and torch caches (Qwen3-TTS,
Whisper large-v3-turbo, SpeechBrain ECAPA and accent ID, UTMOS22).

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
    camera: wide                                         # optional: premium camera keeps the full screen
    beats:
      - say: "Right now, the measure is Hot Days."      # spoken by TTS
        caption: "..."                                   # optional subtitle text (digits, symbols)
        voice: learner                                   # optional role from `voices`
        spotlight: { text: "Hot Days (days)" }           # optional outline for this beat
        spotlight_after: true                            # resolve the outline after the actions
        spotlight_from: { label: "Expand resilience filters panel" }   # box before the actions; the
                                                         # outline grows into `spotlight` as the click lands
        actions: [ { do: click, target: { label: "Zoom in" } } ]
        act_after: 1.2                                   # seconds into the beat before actions start (default 0.2)
        expect: [ "Hot Days (days)" ]                    # visible text after the actions
        drift: true                                      # gentle 3% zoom on a beat with no actions
        hold: 0.25                                       # extra pause after the voice
        take: "2026:r0t1"                                # optional: keep this cloned take (batch seed:take), picked by ear
review_notes: [ ...open questions for the reviewer... ]
```

**Picking a take by ear (CHG-1161):** the automatic checks can pass a take that sounds wrong
(likeness to the speaker is one of three ranking criteria, so a take with very low likeness can win).
List a line's cached takes, listen, and set `take:` on the beat; the voice tool then uses that take.
A highlight measured after a beat's actions (`spotlight_after`, or a target that only appears after
them) is shown once the actions have played out.

`{stamp}` in any script string becomes the take's date and time ("13 Dec 08:14"): use it for names
typed into the app, which refuses a second saved analysis with the same name.

**Writing for the voice:** keep to one idea per beat and short sentences. Use commas
where a pause should fall. Avoid colons and dashes. Spell numbers and units the way
they should be spoken ("twenty forty to twenty sixty", "thirty degrees Celsius") and
put the written form in `caption`. Define a term the first time a video uses it.

**Actions:** `goto`, `click` (add `optional: true` to skip a missing target), `hover`,
`type` (typed at human speed), `clear`, `select`, `select_many`, `open_list`,
`close_list`, `open_right_panel` (opens the results panel and picks a tab), `scroll`,
`press`, `upload` (a hidden file input can be targeted by `css`), `wait` (holds the picture),
`scroll` (add `align: start` or `align: center` to bring a section that just opened into view),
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
