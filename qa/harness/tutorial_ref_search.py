"""Reference-segment search for cloned tutorial voices (CHG-1139).

Which stretch of a speaker's recording makes the best cloning reference? The choice of reference
segment changes intelligibility, naturalness and likeness substantially (Turetzky & Adi, "What
Makes a Good Audio Prompt for Zero-Shot TTS?"), so instead of cutting one segment by script
section, this tool tests several and keeps the best by outcome.

For each speaker it transcribes both recordings in ``qa/voices/originals/`` (Whisper word
timings), cuts candidate segments at sentence boundaries (about 5-18 s; clipped stretches and
repeated retakes skipped), and for each use

* ``teacher_statements`` (teacher recording, no questions),
* ``learner_statements`` (learner recording, no questions),
* ``learner_questions`` (learner recording, at least two questions),

clones two lines no speaker read from every candidate (:class:`tutorial_tts.QwenCloner`, best
of ``--takes``, sentence by sentence, never stretched). Candidates are ranked on wording errors
first, then by mean rank of likeness (ECAPA cosine against the speaker's *other* recording, so
a candidate cannot score by resembling itself), predicted naturalness (UTMOS22) and closeness to
the speaker's own pace. The winner is written to ``qa/voices/refs/<speaker>_<role>_<kind>_best.wav``
with its transcript, and every candidate's scores to ``<out>/<speaker>.json``.

Usage (GPU venv, full ffmpeg on PATH)::

    qa/.venv-tts/bin/python qa/harness/tutorial_ref_search.py --speakers aditi,saurabh,mahendra
"""

from __future__ import annotations

import argparse
import functools
import json
import math
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
from tutorial_tts import QwenCloner, _norm_tokens  # noqa: E402

ORIGINALS = Path("qa/voices/originals")
REFS = Path("qa/voices/refs")
# Lines no speaker read (no shared three-word phrase with the reading scripts), and different from
# the audition lines, so the audition afterwards is not judged on the lines used for selection.
SEARCH_LINES = {
    "teacher_statements": ["The tool uses many climate models. The Statistic decides how their results are combined.",
                           "Under My Portfolio, you'll see your three districts. Use the cross to remove one, or Clear Portfolio to start over."],
    "learner_statements": ["The map looks quite different now.", "Some pins have numbers on them."],
    "learner_questions": ["Could I compare a worse future, further ahead?", "Is there a quicker way to see which stands out?"],
}
TARGET_LENGTHS = (6.0, 10.0, 15.0)


@functools.lru_cache(maxsize=1)
def _asr():
    import torch
    from transformers import pipeline
    from tutorial_asr import MODEL
    return pipeline("automatic-speech-recognition", model=MODEL, dtype=torch.float16, device="cuda:0")


def transcribe_words(path: Path) -> list[dict]:
    """Whisper word timings for a recording: [{"w", "t0", "t1"}]."""
    from tutorial_asr import load_audio, SR
    out = _asr()({"raw": load_audio(path), "sampling_rate": SR}, return_timestamps="word", chunk_length_s=30,
              generate_kwargs={"language": "english", "task": "transcribe"})
    return [{"w": c["text"].strip(), "t0": c["timestamp"][0], "t1": c["timestamp"][1]} for c in out["chunks"]]


def sentences_of(words: list[dict]) -> list[dict]:
    """Group words into sentences at . ? ! ; each {"text", "t0", "t1", "question"}."""
    out, cur = [], []
    for w in words:
        cur.append(w)
        if re.search(r"[.?!]$", w["w"]):
            out.append(cur)
            cur = []
    if cur:
        out.append(cur)
    return [{"text": " ".join(x["w"] for x in s), "t0": s[0]["t0"], "t1": s[-1]["t1"] or s[-1]["t0"],
             "question": s[-1]["w"].endswith("?")} for s in out]


def candidates(sents: list[dict], kind: str, per_kind: int) -> list[dict]:
    """Sentence-aligned windows for one use, spread over the target lengths, retakes skipped."""
    wins, seen = [], []
    for i in range(len(sents)):
        for j in range(i, len(sents)):
            span = sents[i:j + 1]
            dur = span[-1]["t1"] - span[0]["t0"]
            if dur > 18:
                break
            if dur < 4.5:
                continue
            nq = sum(s["question"] for s in span)
            if kind.endswith("questions") and nq < 2:
                continue
            if kind.endswith("statements") and nq:
                continue
            text = " ".join(s["text"] for s in span)
            if re.search(r"\d", text):
                # Whisper writes numbers as digits ("2010"), which never matches how they were spoken
                # ("twenty ten"); a transcript that disagrees with its audio makes the clone finish the
                # reference first (an extra "ten" at the start of every line, 2026-12-11).
                continue
            wins.append({"t0": span[0]["t0"], "t1": span[-1]["t1"], "text": text, "dur": dur,
                         "next_t0": sents[j + 1]["t0"] if j + 1 < len(sents) else None})
    picked, quota = [], max(1, per_kind // len(TARGET_LENGTHS))
    for target in TARGET_LENGTHS:
        taken = 0
        for w in sorted(wins, key=lambda w: abs(w["dur"] - target)):
            if taken >= quota:
                break
            toks = set(_norm_tokens(w["text"]))
            if any(len(toks & s) / max(len(toks), 1) > 0.6 for s in seen):   # overlaps a picked window or a retake
                continue
            picked.append(w)
            seen.append(toks)
            taken += 1
    return picked[:per_kind]


def cut(src: Path, w: dict, dst: Path) -> int:
    """Cut a candidate to 24 kHz mono at -20 LUFS with short fades; return its clipped-sample count."""
    import numpy as np
    t0 = max(0.0, w["t0"] - 0.15)
    t1 = w["t1"] + 0.3 if w["next_t0"] is None else min(w["t1"] + 0.3, w["next_t0"] - 0.05)
    raw = subprocess.run(["ffmpeg", "-v", "error", "-ss", f"{t0:.3f}", "-to", f"{t1:.3f}", "-i", str(src), "-vn", "-ac", "1",
                          "-f", "f32le", "-"], capture_output=True, check=True).stdout
    clipped = int((np.abs(np.frombuffer(raw, np.float32)) >= 0.999).sum())
    subprocess.run(["ffmpeg", "-v", "error", "-y", "-ss", f"{t0:.3f}", "-to", f"{t1:.3f}", "-i", str(src), "-vn", "-ac", "1",
                    "-ar", "24000", "-af", f"loudnorm=I=-20:TP=-2,afade=t=in:d=0.05,afade=t=out:st={max(0.0, t1 - t0 - 0.15):.2f}:d=0.15",
                    str(dst)], check=True)
    dst.with_suffix(".txt").write_text(w["text"] + "\n", encoding="utf-8")
    return clipped


def main(argv: Optional[list[str]] = None) -> int:
    """Search reference segments for each speaker and install the winners; 2 on bad input."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--speakers", required=True)
    ap.add_argument("--out", type=Path, default=Path("qa/voices/tests/ref_search"))
    ap.add_argument("--per-kind", type=int, default=6)
    ap.add_argument("--takes", type=int, default=2)
    a = ap.parse_args(argv)
    cache = Path.home() / ".cache" / "irt-tutorial-tts"
    cache.mkdir(parents=True, exist_ok=True)
    cloner = QwenCloner(takes=a.takes)
    for spk in a.speakers.split(","):
        files = {r: next(iter(sorted(ORIGINALS.glob(f"{spk}_{r}.*"))), None) for r in ("teacher", "learner")}
        if not all(files.values()):
            print(f"{spk}: missing recordings, skipped", file=sys.stderr)
            continue
        d = a.out / spk
        d.mkdir(parents=True, exist_ok=True)
        anchors = {r: cloner.judge.embedding(files[r]) for r in files}
        sents = {r: sentences_of(transcribe_words(files[r])) for r in files}
        result = {}
        for kind, lines in SEARCH_LINES.items():
            role = kind.split("_")[0]
            other = "learner" if role == "teacher" else "teacher"
            rows = []
            for ci, w in enumerate(candidates(sents[role], kind, a.per_kind)):
                ref = d / f"{kind}_c{ci}.wav"
                clipped = cut(files[role], w, ref)
                import soundfile as sf
                if clipped > 20 or sf.info(str(ref)).duration < 3.0:   # clipping, or bad word timings
                    print(f"  {spk} {kind} c{ci}: skipped (clipped {clipped}, {sf.info(str(ref)).duration:.1f} s)")
                    continue
                own = 60.0 * len(_norm_tokens(w["text"])) / max(w["dur"], 0.1)
                sims, moss, errs, paces = [], [], 0, []
                try:
                    for li, text in enumerate(lines):
                        out = d / f"{kind}_c{ci}_l{li}.wav"
                        cloner.voice(text, ref, out, cache, out.stem)
                        rep = cloner.report[out.stem]
                        sims.append(float(cloner.judge.embedding(out) @ anchors[other]))
                        moss.append(rep["mos"])
                        errs += 0 if rep["wording_ok"] else 1
                        paces.append(abs(math.log(max(rep["wpm"], 1) / max(own, 1))))
                except RuntimeError as e:   # e.g. the model cannot build a prompt from this segment
                    print(f"  {spk} {kind} c{ci}: skipped ({str(e)[:80]})")
                    continue
                rows.append({"candidate": ci, "file": ref.name, "t0": round(w["t0"], 2), "t1": round(w["t1"], 2),
                             "seconds": round(w["dur"], 1), "text": w["text"], "clipped": clipped,
                             "likeness": round(sum(sims) / len(sims), 3), "naturalness": round(sum(moss) / len(moss), 3),
                             "wording_errors": errs, "pace_gap": round(sum(paces) / len(paces), 3), "own_wpm": round(own, 1)})
                print(f"  {spk} {kind} c{ci} ({w['dur']:.1f}s): likeness {rows[-1]['likeness']:.3f}, "
                      f"naturalness {rows[-1]['naturalness']:.2f}, errors {errs}, pace gap {rows[-1]['pace_gap']:.2f}", flush=True)
            if not rows:
                continue
            def rank(key, rev):
                order = sorted(range(len(rows)), key=lambda i: key(rows[i]), reverse=rev)
                return {i: r for r, i in enumerate(order)}
            rl, rn, rp = rank(lambda r: r["likeness"], True), rank(lambda r: r["naturalness"], True), rank(lambda r: r["pace_gap"], False)
            for i, r in enumerate(rows):
                r["mean_rank"] = round((rl[i] + rn[i] + rp[i]) / 3, 2)
            best = min(rows, key=lambda r: (r["wording_errors"], r["mean_rank"]))
            dst = REFS / f"{spk}_{role}_{kind.split('_')[1]}_best.wav"
            shutil.copyfile(d / best["file"], dst)
            shutil.copyfile((d / best["file"]).with_suffix(".txt"), dst.with_suffix(".txt"))
            result[kind] = {"best": best, "candidates": rows}
            print(f"  -> {spk} {kind}: candidate {best['candidate']} ({best['seconds']} s, {best['t0']}-{best['t1']} s) -> {dst}")
        (a.out / f"{spk}.json").write_text(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
