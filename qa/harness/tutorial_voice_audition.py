"""Voice audition for the tutorials (CHG-1138): which recorded speakers clone well enough to use?

Every speaker with reference clips in ``qa/voices/refs/`` voices the same test lines in both
roles. The lines come from other tutorial scripts and share no three-word phrase with the reading
scripts the speakers recorded, so the model has to say something it never heard them say. It
runs through the production path (:class:`tutorial_tts.QwenCloner`: best of 4 takes, wording and
question checks, never time-stretched). Each kept clip is then scored:

* **similarity**: cosine similarity between SpeechBrain ECAPA speaker embeddings
  (``speechbrain/spkrec-ecapa-voxceleb``, Apache-2.0) of the clone and of the speaker's own
  recording in that role. Same-speaker pairs usually score well above different-speaker pairs;
  the table also prints the best *other* speaker, so a clone that drifted towards another voice shows.
* **wording**: lines where Whisper heard the script word for word (number style aside).
* **questions**: yes/no and echo questions whose last syllable rises.
* **pace**: the kept takes' words a minute, next to the speaker's own pace in the recording.
* **accent**: the accent classifier's top label (``Jzuluaga/accent-id-commonaccent_ecapa``).

It writes ``<out>/<speaker>_audition.mp3`` (a 6 s excerpt of the real recording, then the
teacher lines, then the learner lines), ``<out>/audition.json`` and prints a summary table.

Usage (GPU venv, full ffmpeg on PATH)::

    qa/.venv-tts/bin/python qa/harness/tutorial_voice_audition.py --out qa/voices/tests/audition [--speakers aditi,saurabh]
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
from tutorial_tts import QwenCloner, needs_rise  # noqa: E402

REFS = Path("qa/voices/refs")
ORIGINALS = Path("qa/voices/originals")
# Fair test: lines no speaker read. Each shares no three-word phrase with the reading scripts in
# docs/tutorials/voice_recording/ (checked 2026-12-11), so the model cannot echo the reference.
TEACHER_LINES = [
    "With its Resilience Profile. It shows how much a hazard is expected to change there, and how the district compares with its neighbours.",
    "The tool accepts a CSV file, an Excel spreadsheet, or a zipped shapefile.",
    "It can. A place that's already hot may change little, while a cooler place may change the most. The legend title always says which one you're looking at.",
    "Nearby pins are grouped, and the number shows how many sites each group holds.",
]
LEARNER_LINES = [
    "We have offices and warehouses all over the country. Can I check each of them?",
    "It's warning me about something.",
    "Will all this be gone when I close the browser?",
    "So that's the one for comparing places across the country?",
    "Where did they go?",
    "They all gain about fifty hot days a year.",
]


def embed_model():
    """Load the ECAPA speaker-verification encoder (downloads once into the Hugging Face cache)."""
    import torch
    from speechbrain.inference.speaker import EncoderClassifier
    dev = "cuda" if torch.cuda.is_available() else "cpu"
    return EncoderClassifier.from_hparams(source="speechbrain/spkrec-ecapa-voxceleb",
                                          savedir=str(Path.home() / ".cache" / "irt-spkrec-ecapa"),
                                          run_opts={"device": dev})


def load16k(path: Path):
    """Decode any audio file to a 16 kHz mono float tensor with ffmpeg."""
    import numpy as np
    import torch
    raw = subprocess.run(["ffmpeg", "-v", "error", "-i", str(path), "-vn", "-ac", "1", "-ar", "16000", "-f", "f32le", "-"],
                         capture_output=True, check=True).stdout
    return torch.from_numpy(np.frombuffer(raw, dtype=np.float32).copy()).unsqueeze(0)


def embedding(model, path: Path):
    """L2-normalised speaker embedding of one file."""
    import torch
    e = model.encode_batch(load16k(path)).squeeze()
    return torch.nn.functional.normalize(e, dim=0)


def accent_top(paths: list[Path]) -> dict[str, str]:
    """Top accent label per clip, from the accent checker's classifier."""
    import torch
    import torchaudio
    from speechbrain.inference.classifiers import EncoderClassifier
    dev = "cuda" if torch.cuda.is_available() else "cpu"
    clf = EncoderClassifier.from_hparams(source="Jzuluaga/accent-id-commonaccent_ecapa",
                                         savedir=str(Path.home() / ".cache" / "irt-accent-id"), run_opts={"device": dev})
    out = {}
    for p in paths:
        wav = load16k(p)
        o = clf.classify_batch(wav)
        out[p.name] = clf.hparams.label_encoder.decode_ndim(int(o[0][0].argmax()))
    return out


def noise_floor_db(path: Path) -> float:
    """Level (dBFS) of the quietest 10% of 30 ms frames: how much room noise the clone carries."""
    import numpy as np
    x = load16k(path).squeeze().numpy()
    fr = 480
    r = np.array([np.sqrt((x[i:i + fr] ** 2).mean()) for i in range(0, len(x) - fr, fr)])
    q = np.sort(r)[: max(3, len(r) // 10)]
    return float(20 * np.log10(np.sqrt((q ** 2).mean()) + 1e-9))


def main(argv: Optional[list[str]] = None) -> int:
    """Voice the test lines for every speaker, score them and write the samplers; 2 on bad input."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--speakers", help="comma-separated names (default: every speaker with refs)")
    ap.add_argument("--best", action="store_true",
                    help="use the segments chosen by tutorial_ref_search.py (<speaker>_<role>_<kind>_best.wav)")
    ap.add_argument("--joined", action="store_true",
                    help="use joined references (<speaker>_<role>_<kind>_joined.wav: 2-3 best segments, 15-30 s), "
                         "falling back to the _best clip where no joined version exists")
    a = ap.parse_args(argv)
    names = a.speakers.split(",") if a.speakers else sorted({p.name.split("_")[0] for p in REFS.glob("*_teacher_explaining.wav")})
    a.out.mkdir(parents=True, exist_ok=True)
    cache = Path.home() / ".cache" / "irt-tutorial-tts"
    cache.mkdir(parents=True, exist_ok=True)

    cloner = QwenCloner()
    clips: list[dict] = []
    for spk in names:
        if a.joined:
            pick = lambda name: (REFS / f"{spk}_{name}_joined.wav") if (REFS / f"{spk}_{name}_joined.wav").exists() \
                else REFS / f"{spk}_{name}_best.wav"
            roles = {"teacher": (TEACHER_LINES, pick("teacher_statements"), pick("learner_questions")),
                     "learner": (LEARNER_LINES, pick("learner_statements"), pick("learner_questions"))}
        elif a.best:
            roles = {"teacher": (TEACHER_LINES, REFS / f"{spk}_teacher_statements_best.wav", REFS / f"{spk}_learner_questions_best.wav"),
                     "learner": (LEARNER_LINES, REFS / f"{spk}_learner_statements_best.wav", REFS / f"{spk}_learner_questions_best.wav")}
        else:
            roles = {"teacher": (TEACHER_LINES, REFS / f"{spk}_teacher_explaining.wav", REFS / f"{spk}_teacher_explaining.wav"),
                     "learner": (LEARNER_LINES, REFS / f"{spk}_learner_hello_curious.wav", REFS / f"{spk}_learner_questions.wav")}
        for role, (lines, ref_s, ref_q) in roles.items():
            if not ref_s.exists() or not ref_q.exists():
                print(f"{spk} {role}: missing reference clips, skipped", file=sys.stderr)
                continue
            for i, text in enumerate(lines, 1):
                out = a.out / f"{spk}_{role}_{i}.wav"
                cloner.voice(text, (ref_s, ref_q), out, cache, out.stem)
                rep = cloner.report[out.stem]
                clips.append({"speaker": spk, "role": role, "line": i, "text": text, "file": out.name,
                              "ref": ref_q.name if text.rstrip().endswith("?") else ref_s.name,
                              "wording_ok": rep["wording_ok"], "rise_needed": needs_rise(text),
                              "rise_st": rep["rise_st"], "rise_ok": rep["rise_ok"], "wpm": rep["wpm"], "ref_wpm": rep["ref_wpm"],
                              "mos": rep["mos"], "takes_passed": rep["takes_passed"], "takes_total": rep["takes_total"]})
                print(f"  {spk:9s} {role:7s} {i}: {rep['wpm']:5.0f} wpm, naturalness {rep['mos']:.2f}, "
                      f"passed {rep['takes_passed']}/{rep['takes_total']}")

    model = embed_model()
    own = {}
    for spk in names:
        for role in ("teacher", "learner"):
            src = next(iter(sorted(ORIGINALS.glob(f"{spk}_{role}.*"))), None)
            if src:
                own[(spk, role)] = embedding(model, src)
    accents = accent_top([a.out / c["file"] for c in clips])
    for c in clips:
        e = embedding(model, a.out / c["file"])
        c["similarity"] = round(float(e @ own[(c["speaker"], c["role"])]), 3)
        others = {s: float(e @ own[(s, c["role"])]) for s in names if s != c["speaker"] and (s, c["role"]) in own}
        if others:
            c["closest_other"], c["closest_other_sim"] = max(others.items(), key=lambda kv: kv[1])
            c["closest_other_sim"] = round(c["closest_other_sim"], 3)
        c["accent"] = accents.get(c["file"], "?")
        c["noise_floor_db"] = round(noise_floor_db(a.out / c["file"]), 1)
    (a.out / "audition.json").write_text(json.dumps(clips, indent=2))

    # Listening files: real recording excerpt, 1 s gap, teacher lines, 1.5 s gap, learner lines.
    for spk in names:
        mine = [c for c in clips if c["speaker"] == spk]
        if not mine:
            continue
        src = next(iter(sorted(ORIGINALS.glob(f"{spk}_teacher.*"))))
        parts = [a.out / f"_{spk}_real.wav"]
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-ss", "3", "-t", "6", "-i", str(src), "-vn", "-ac", "1", "-ar", "48000",
                        "-af", "loudnorm=I=-20:TP=-2,afade=t=out:st=5.6:d=0.4", str(parts[0])], check=True)
        gap = a.out / "_gap.wav"
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "lavfi", "-t", "0.9", "-i", "anullsrc=r=48000:cl=mono", str(gap)], check=True)
        seq = [parts[0], gap, gap]
        for role in ("teacher", "learner"):
            for c in [c for c in mine if c["role"] == role]:
                seq += [a.out / c["file"], gap]
            seq.append(gap)
        lst = a.out / f"_{spk}_list.txt"
        lst.write_text("".join(f"file '{p.resolve()}'\n" for p in seq))
        subprocess.run(["ffmpeg", "-v", "error", "-y", "-f", "concat", "-safe", "0", "-i", str(lst), "-c:a", "libmp3lame",
                        "-b:a", "160k", str(a.out / f"{spk}_audition.mp3")], check=True)

    print("\nspeaker   role     similarity (closest other)   wording  questions rising  pace (own)   noise   accent")
    for spk in names:
        for role in ("teacher", "learner"):
            cs = [c for c in clips if c["speaker"] == spk and c["role"] == role]
            if not cs:
                continue
            sim = sum(c["similarity"] for c in cs) / len(cs)
            oth = max(cs, key=lambda c: c.get("closest_other_sim", 0))
            rq = [c for c in cs if c["rise_needed"]]
            wpm = sum(c["wpm"] for c in cs) / len(cs)
            acc = ",".join(sorted({c["accent"] for c in cs}))
            print(f"{spk:9s} {role:7s}  {sim:5.2f} ({oth.get('closest_other', '-')} {oth.get('closest_other_sim', 0):.2f})"
                  f"{'':8s}{sum(c['wording_ok'] for c in cs)}/{len(cs)}     {sum(c['rise_ok'] for c in rq)}/{len(rq)}"
                  f"{'':12s}{wpm:4.0f} ({cs[0]['ref_wpm']:.0f})   {sum(c['noise_floor_db'] for c in cs) / len(cs):6.1f}  {acc}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
