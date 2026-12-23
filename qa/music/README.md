# Tutorial music library

This folder holds every music cue approved for the IRT video tutorials, and only those.
The audio files are gitignored because they are large. This README is tracked and records
how each file was made, so any of them can be regenerated.

- **Generator:** `qa/harness/tutorial_music.py`, using ACE-Step 1.5 (MIT licence; the model
  card says its output may be used commercially). It runs locally on the GPU.
- **Command:** `~/src/ACE-Step-1.5/.venv/bin/python qa/harness/tutorial_music.py --out <dir> --cues <cue> [--takes N] [--seeds a,b]`
- **Prompts:** each cue's full text prompt is in the `CUES` table of the generator. The
  "Prompt" column below copies it as it was when the take was made.
- **Format:** WAV, 48 kHz stereo. Takes are 120 s; stings are 10 s.
- **Regenerating a take:** pass the same cue, model settings and seed with `--seeds`.
  Treat a regenerated take as a close match, not a guaranteed bit-identical copy.

## Approved cues

| File | Use | Cue | BPM | Key | Seed | Model settings |
|---|---|---|---|---|---|---|
| `sting_1.wav` | Intro or outro | `sting` | 112 | D major | 2748193198 | A |
| `sting_2.wav` | Intro or outro | `sting` | 112 | D major | 4041062807 | A |
| `theme_acoustic_1.wav` | Theme | `theme_acoustic` | 112 | D major | 906372701 | A |
| `theme_india_1.wav` | Theme | `theme_india` | 108 | G major | 1074942010 | A |
| `theme_india_2.wav` | Theme | `theme_india` | 108 | G major | 2479144213 | A |

**Model settings**

- **A** (round 1, 2026-12-10): DiT `acestep-v15-xl-sft` with only 8 diffusion steps and
  CFG 7.0. The planning LM did not load (the script asked for `acestep-5Hz-lm-4B`, which
  is not installed), so these takes had no structure plan. Use the same settings to
  reproduce them. These were the generator's defaults when the approved takes were made.
- **B** (from 2026-12-11, current defaults): DiT `acestep-v15-xl-sft`, 50 steps (the
  model card's value), CFG 7.0, shift 1.0, planning LM `acestep-5Hz-lm-1.7B`. The
  generator now stops if the LM fails to load.

## Prompts

| Cue | Prompt |
|---|---|
| `sting` | short bright uplifting logo sting, quick marimba and ukulele flourish rising to a happy resolved major chord, light shimmer, instrumental, no vocals |
| `theme_acoustic` | bright acoustic pop with ukulele strums, plucked acoustic guitar, marimba melody, light hand claps, soft kick drum and warm bass, instrumental, no vocals, joyful, optimistic, warm and friendly, simple catchy major-key melody, steady light groove, clean modern mix, background music for a friendly software tutorial video |
| `theme_india` | joyful Indian folk-pop fusion with santoor melody, light tabla groove, plucked acoustic guitar, soft hand claps and warm bass, instrumental, no vocals, joyful, optimistic, warm and friendly, simple catchy major-key melody, steady light groove, clean modern mix, background music for a friendly software tutorial video |

## Rejected (not kept here)

- **2026-12-10:** `theme_piano` (both takes), and `theme_acoustic_2` (garbles partway through).
- **2026-12-11:** `theme_bach` and `theme_classical` (the classical style doesn't suit the
  tutorials), and the first two `theme_flamenco` takes, which were made with settings A and
  garbled in places.
