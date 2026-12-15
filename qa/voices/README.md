# Tutorial voice recordings

These are reference recordings for cloning the two tutorial narrator voices (teacher and
learner) with Qwen3-TTS. The speakers read the scripts in
`docs/tutorials/voice_recording/voice_reading_scripts.docx`.

**The audio is personal data. Never commit it.** `qa/.gitignore` ignores everything in this
folder except this README. Copy recordings onto other machines only for tutorial work.

## Speakers

| Speaker | Files (`originals/`) | Roles recorded | Received | Consent |
|---|---|---|---|---|
| Aditi | `aditi_teacher.mp4`, `aditi_learner.mp4` | Teacher, learner | 2026-12-11 | Provided |
| Sandra | `sandra_teacher.aac`, `sandra_learner.aac` | Teacher, learner | 2026-12-11 | Provided |
| Prathna | `prathna_teacher.mp4`, `prathna_learner.mp4` | Teacher, learner | 2026-12-11 | Provided |
| Saurabh | `saurabh_teacher.mp4`, `saurabh_learner.mp4` | Teacher, learner | 2026-12-11 | Provided |
| Shivaram | `shivaram_teacher.mpeg`, `shivaram_learner.mpeg` | Teacher, learner | 2026-12-11 | Provided |
| Mahendra | `mahendra_teacher.m4a`, `mahendra_learner.m4a` | Teacher, learner | 2026-12-11 | Provided |

Consent was given on the voice consent form (`docs/tutorials/voice_recording/voice_consent_form.docx`).
The signed forms are kept by the tutorial team and are not stored in this repo.

## Files

- **`originals/`:** the recordings as received, byte for byte (checked by SHA-256). Only the
  file names were changed: `student` became `learner` to match the scripts, and a stray
  double dot was removed.

  | File | Length | Format |
  |---|---|---|
  | `aditi_teacher.mp4` | 1:24 | AAC, mono, 48 kHz |
  | `aditi_learner.mp4` | 0:54 | AAC, mono, 48 kHz |
  | `sandra_teacher.aac` | 1:22 | AAC, 2 identical channels, 48 kHz |
  | `sandra_learner.aac` | 1:03 | AAC, 2 identical channels, 48 kHz |
  | `prathna_teacher.mp4` | 1:45 | AAC, mono, 48 kHz (65 kb/s) |
  | `prathna_learner.mp4` | 1:12 | AAC, mono, 48 kHz (65 kb/s) |
  | `saurabh_teacher.mp4` | 1:47 | AAC, mono, 48 kHz |
  | `saurabh_learner.mp4` | 1:20 | AAC, mono, 48 kHz |
  | `shivaram_teacher.mpeg` | 1:39 | MP3, stereo, 48 kHz |
  | `shivaram_learner.mpeg` | 1:13 | MP3, stereo, 48 kHz |
  | `mahendra_teacher.m4a` | 1:47 | AAC, mono, 44.1 kHz |
  | `mahendra_learner.m4a` | 1:10 | AAC, mono, 44.1 kHz |

- **`refs/`:** reference clips for cloning, cut from the originals (24 kHz mono, levelled to
  -20 LUFS). Each `<clip>.wav` has its word-for-word transcript in `<clip>.txt`, written to
  match what the speaker actually said (checked with `qa/harness/tutorial_asr.py`).

  | Clip | From | Span (s) | Typical pitch |
  |---|---|---|---|
  | `aditi_learner_hello_curious` | `aditi_learner.mp4` | 0.0–18.6 | ~224 Hz |
  | `aditi_teacher_explaining` | `aditi_teacher.mp4` | 13.1–29.0 | ~224 Hz |
  | `mahendra_learner_hello_curious` | `mahendra_learner.m4a` | 0.0–24.0 | ~132 Hz |
  | `mahendra_teacher_explaining` | `mahendra_teacher.m4a` | 16.8–38.3 | ~132 Hz |
  | `prathna_learner_hello_curious` | `prathna_learner.mp4` | 0.0–23.9 | ~223 Hz |
  | `prathna_teacher_explaining` | `prathna_teacher.mp4` | 16.2–37.5 | ~223 Hz |
  | `sandra_learner_hello_curious` | `sandra_learner.aac` | 0.0–19.9 | ~222 Hz |
  | `sandra_teacher_explaining` | `sandra_teacher.aac` | 12.7–29.1 | ~222 Hz |
  | `saurabh_learner_hello_curious` | `saurabh_learner.mp4` | 0.0–25.9 | ~180 Hz |
  | `saurabh_teacher_explaining` | `saurabh_teacher.mp4` | 22.9–44.6 | ~180 Hz |
  | `shivaram_learner_hello_curious` | `shivaram_learner.mpeg` | 0.0–23.3 | ~125 Hz |
  | `shivaram_teacher_explaining` | `shivaram_teacher.mpeg` | 15.0–35.5 | ~125 Hz |

  Teacher clips are the "Patient explaining" section. Learner clips are "Friendly hello"
  plus "Curious". Each `.txt` is Whisper's transcript of that clip (all 12 checked). The
  Mahendra clips contain a few clipped samples (27–38), so listen for distortion in his
  clone.

## Casting (user decision 2026-12-11)

Aditi teaches in all eight videos; Saurabh and Mahendra alternate as the learner (01, 03, 05, 07
Saurabh; 02, 04, 06, 08 Mahendra). Sandra's clone is not usable (room noise; user review); Prathna
and Shivaram are not cast. Production references, chosen by `qa/harness/tutorial_ref_search.py`
(several segments tested on lines no speaker read; transcripts without digits):

| Speaker | Teacher (statements) | Learner (statements) | Learner (questions) |
|---|---|---|---|
| Aditi | `aditi_teacher_statements_best` | `aditi_learner_statements_best` | `aditi_learner_questions_best` |
| Saurabh | `saurabh_teacher_statements_best` | `saurabh_learner_statements_best` | `saurabh_learner_questions_best` |
| Mahendra | `mahendra_teacher_statements_best` | `mahendra_learner_statements_best` | `mahendra_learner_questions_best` |

Each winner's span, words and scores are in `qa/voices/tests/ref_search/<speaker>.json`
(gitignored). The earlier `*_explaining`, `*_hello_curious` and `*_questions` clips are kept for
comparison only.

## Intake check (2026-12-11)

- **Clipping:** none, except Mahendra (see below).
- **Background noise:**
  - **Aditi:** very quiet, about 45 dB below the speech.
  - **Sandra:** about 32 dB below the speech. Acceptable, but a clone may carry some room
    tone.
  - **Prathna:** about 32–35 dB below the speech, like Sandra. Her files are at a lower bit
    rate (65 kb/s), which is still fine for cloning.
  - **Saurabh:** very quiet, about 45–49 dB below the speech.
  - **Shivaram:** about 33 dB below the speech, with a little more hum than the others.
    His files are real stereo; mix them down to mono.
  - **Mahendra:** very quiet background (58–60 dB), but recorded loud: 139 and 210 clipped
    samples.
- **Sandra's files:** both end with a truncated final audio frame. This costs a fraction of a
  second at the very end.
- **Accent:** `qa/harness/tutorial_accent_check.py` ranked Indian first in 21 of 21 clips (15 s
  each) from Aditi and Sandra, and in 38 of 39 from Saurabh, Shivaram and Mahendra.
- **Wording** (Whisper large-v3-turbo; most differences are only number and spelling style):
  - **Aditi, learner:** a retake left in the middle ("...Let's end it. The baseline...").
  - **Aditi, teacher:** "Thank you for watching" is missing.
  - **Sandra, learner:** drops "follow", says "each State" and "And I can save this".
  - **Sandra, teacher:** a few stumbles, e.g. "from 2040 to 20 2060" and "got got it".
  - **Prathna:** closest to the script; drops "Hmm" and says "or I can come back".
  Cut reference clips only from clean stretches.

## Retention and withdrawal

These terms are from the consent form. Keep the recordings, their transcripts and any voice
model made from them only while the tutorials are in use. Delete them within 30 days of a
speaker withdrawing consent, or of the tutorials being retired, whichever comes first. On a
withdrawal, also stop new narration with that voice straight away, and re-voice or remove
the published tutorials that use it within 60 days.

To delete a speaker's data: remove their files from `originals/` and `refs/`, plus any
generated voice prompts or cached clones made from them. Then record the deletion date here.
