# Voice recording pack (CHG-1131)

Printable A4 documents for recording the two tutorial voices to be cloned with Qwen3-TTS
(teacher and learner; see `../README.md`).

| File | What it is |
|---|---|
| `voice_reading_scripts.docx` | A one-page recording guide, then the teacher and learner scripts: six mood sections each, about 90 s of speech per voice |
| `voice_consent_form.docx` | Consent to record a voice and use a generated voice made from it for the IRT tutorials (one form per speaker) |
| `make_docs.js` | Regenerates both: `NODE_PATH=<dir with the docx npm package> node make_docs.js .` |

The scripts double as the transcripts for the cloning references, so speakers read them word
for word. Each mood section can serve as its own reference clip, e.g. "Patient explaining"
for most teacher lines and "Curious" for learner questions.

Status 2026-12-12: reading scripts v1.1 (clean-recording guidance added from the 2026-12-11 recordings: soft rooms, no echo, phone noise reduction off, 15-20 cm, airplane mode, 10 s of room silence, a level test); consent form v1.0. 2026-12-10: draft v1.0. The consent form names Foundation for Resilience Actions (taken
from the web app footer); have legal or HR review it before use.
