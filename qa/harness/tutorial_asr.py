"""Speech-to-text check for tutorial audio with Whisper large-v3-turbo (CHG-1135).

Transcribes WAV/MP4/AAC files locally on the GPU (OpenAI Whisper, MIT licence, model
``openai/whisper-large-v3-turbo`` from the Hugging Face cache; nothing is uploaded). Use it to
check that a recording or a generated narration line says what the script says.

* With only paths: prints each transcript, and with ``--words``, each word's start and end time.
* With ``--expect "text"`` (one per path, in order) or ``--expect-file`` (a JSON
  ``{path: text}``): also prints the word error rate (WER) and every differing word.

Words are compared after lower-casing and dropping punctuation. Numbers are not normalised:
a script that says "nineteen ninety" and a transcript that says "1990" count as different,
so read the diff, not only the WER.

Usage (GPU venv)::

    qa/.venv-tts/bin/python qa/harness/tutorial_asr.py clip.wav [--expect "text"] [--words] [--json out.json]

Requires ``transformers``, ``torch`` and a full ``ffmpeg`` on PATH (for decoding).
"""

from __future__ import annotations

import argparse
import difflib
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Optional

import numpy as np

MODEL = "openai/whisper-large-v3-turbo"
SR = 16000


def load_audio(path: Path) -> np.ndarray:
    """Decode any audio/video file to 16 kHz mono float32 with ffmpeg.

    Raises:
        RuntimeError: when ffmpeg cannot decode the file.
    """
    r = subprocess.run(["ffmpeg", "-v", "error", "-i", str(path), "-vn", "-ac", "1", "-ar", str(SR),
                        "-f", "f32le", "-"], capture_output=True)
    if not r.stdout:
        raise RuntimeError(f"ffmpeg could not decode {path}: {r.stderr.decode()[:300]}")
    return np.frombuffer(r.stdout, dtype=np.float32).copy()


def norm_words(text: str) -> list[str]:
    """Lower-case, unify apostrophes, drop punctuation except in-word apostrophes and hyphens."""
    text = text.lower().replace("’", "'").replace("‘", "'")
    return re.findall(r"[a-z0-9]+(?:['-][a-z0-9]+)*", text)


def word_diff(expected: str, heard: str) -> tuple[float, list[str]]:
    """Return (WER, list of human-readable differences) between expected and heard text."""
    e, h = norm_words(expected), norm_words(heard)
    sm = difflib.SequenceMatcher(a=e, b=h, autojunk=False)
    errors, diffs = 0, []
    for op, i1, i2, j1, j2 in sm.get_opcodes():
        if op == "equal":
            continue
        errors += max(i2 - i1, j2 - j1)
        diffs.append(f"{op}: script '{' '.join(e[i1:i2])}' -> heard '{' '.join(h[j1:j2])}'")
    return (errors / max(len(e), 1)), diffs


def main(argv: Optional[list[str]] = None) -> int:
    """Transcribe each path and optionally compare with expected text; return 2 on bad input."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("paths", nargs="+", type=Path)
    ap.add_argument("--expect", action="append", help="expected text, one per path in order")
    ap.add_argument("--expect-file", type=Path, help="JSON {path: expected text}")
    ap.add_argument("--words", action="store_true", help="print word timestamps")
    ap.add_argument("--json", type=Path, help="write results (text, chunks, wer, diffs) here")
    a = ap.parse_args(argv)

    expected: dict[str, str] = {}
    if a.expect:
        if len(a.expect) != len(a.paths):
            print("give one --expect per path", file=sys.stderr)
            return 2
        expected = {str(p): t for p, t in zip(a.paths, a.expect)}
    if a.expect_file:
        expected.update(json.loads(a.expect_file.read_text(encoding="utf-8")))

    import torch
    from transformers import pipeline

    asr = pipeline("automatic-speech-recognition", model=MODEL, torch_dtype=torch.float16, device="cuda:0")
    results = []
    for p in a.paths:
        audio = load_audio(p)
        out = asr({"raw": audio, "sampling_rate": SR}, return_timestamps="word", chunk_length_s=30,
                  generate_kwargs={"language": "english", "task": "transcribe"})
        text = out["text"].strip()
        rec = {"path": str(p), "seconds": round(len(audio) / SR, 2), "text": text,
               "words": [{"w": c["text"].strip(), "t0": c["timestamp"][0], "t1": c["timestamp"][1]}
                         for c in out.get("chunks", [])]}
        print(f"== {p} ({rec['seconds']} s)\n{text}")
        if a.words:
            for w in rec["words"]:
                print(f"   {w['t0']:7.2f} {w['t1'] if w['t1'] is not None else float('nan'):7.2f}  {w['w']}")
        exp = expected.get(str(p))
        if exp is not None:
            rec["wer"], rec["diffs"] = word_diff(exp, text)
            print(f"   WER {rec['wer']:.1%}" + ("" if rec["diffs"] else "  (word for word)"))
            for d in rec["diffs"]:
                print(f"   {d}")
        results.append(rec)
    if a.json:
        a.json.write_text(json.dumps(results, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
