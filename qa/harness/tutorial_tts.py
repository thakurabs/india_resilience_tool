"""Tutorial narration (CHG-1123, beats CHG-1125): one audio clip per beat, with measured lengths.

Reads a ``docs/tutorials/<id>/script.yaml`` and voices every beat's ``say`` text
with edge-tts (Microsoft neural voices; default ``en-IN-NeerjaNeural``). This sends the
narration text, and nothing else, to Microsoft's online read-aloud service. Each clip is
converted to 48 kHz mono 16-bit WAV with ffmpeg so the compositor can lay the clips on
one track and measure exact durations.

Clips are cached by a hash of (voice, rate, text), so editing one beat only
re-voices that beat.

Usage::

    python3 qa/harness/tutorial_tts.py docs/tutorials/01_first_three_minutes/script.yaml \
        --out qa/runs/<capture_dir>/audio [--voice en-IN-NeerjaNeural] [--rate +0%]

A script maps roles to voices (``voices: {narrator: ..., learner: ...}``); a role is a
voice name or ``{voice, rate, pitch}`` (e.g. ``{voice: en-IN-PrabhatNeural, rate: "+8%",
pitch: "+4Hz"}``). A beat sets ``voice: learner`` and may override ``rate``/``pitch``.
``--voice`` overrides the narrator.

Writes ``<out>/<segment>.<beat>.wav`` and ``<out>/durations.json``
(``{"voice", "rate", "seconds": {id: s}, "files": {id: name}}``), which
``tutorial_compose.py --audio-dir`` reads.

Requires: the ``edge-tts`` command (``uv tool install edge-tts``) and a full ``ffmpeg`` on PATH.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import time
import wave
from pathlib import Path
from typing import Optional

import yaml

DEFAULT_VOICE = "en-IN-NeerjaNeural"


def voice_segment(text: str, voice: str, rate: str, out_wav: Path, cache: Path, pitch: str = "+0Hz") -> float:
    """Voice one beat into ``out_wav`` and return its length in seconds.

    Args:
        text: narration text.
        voice: edge-tts voice name.
        rate: edge-tts rate, e.g. "+0%" or "-5%".
        out_wav: destination WAV.
        cache: cache folder for MP3s keyed by content hash.

    Raises:
        RuntimeError: when edge-tts or ffmpeg fails.
    """
    key = hashlib.sha256(f"{voice}|{rate}|{pitch}|{text}".encode("utf-8")).hexdigest()[:16]
    mp3 = cache / f"{key}.mp3"
    for attempt in range(1, 5):
        if mp3.exists() and mp3.stat().st_size > 1000:
            break
        # The online service fails now and then; retry with a short back-off.
        r = subprocess.run(["edge-tts", "--voice", voice, f"--rate={rate}", f"--pitch={pitch}", "--text", text,
                            "--write-media", str(mp3)], capture_output=True, text=True)
        if r.returncode == 0 and mp3.exists() and mp3.stat().st_size > 1000:
            break
        mp3.unlink(missing_ok=True)
        if attempt == 4:
            raise RuntimeError(f"edge-tts failed after 4 tries: {r.stderr.strip()[:300]}")
        time.sleep(2 * attempt)
    r = subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", str(mp3), "-ar", "48000", "-ac", "1",
                        "-sample_fmt", "s16", str(out_wav)], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"ffmpeg failed on {mp3}: {r.stderr.strip()[:300]}")
    with wave.open(str(out_wav), "rb") as w:
        return w.getnframes() / w.getframerate()


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("script", type=Path)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--voice", default=DEFAULT_VOICE)
    ap.add_argument("--rate", default="+0%")
    a = ap.parse_args(argv)

    for tool in ("edge-tts", "ffmpeg"):
        if not shutil.which(tool):
            print(f"missing '{tool}' on PATH (see module docstring)", file=sys.stderr)
            return 2
    try:
        script = yaml.safe_load(a.script.read_text(encoding="utf-8"))
    except OSError as e:
        print(f"cannot read {a.script}: {e}", file=sys.stderr)
        return 2
    a.out.mkdir(parents=True, exist_ok=True)
    cache = Path.home() / ".cache" / "irt-tutorial-tts"
    cache.mkdir(parents=True, exist_ok=True)

    voices: dict = dict(script.get("voices") or {})
    if a.voice != DEFAULT_VOICE or "narrator" not in voices:
        voices["narrator"] = {**(voices["narrator"] if isinstance(voices.get("narrator"), dict) else {}), "voice": a.voice}
    seconds: dict[str, float] = {}
    files: dict[str, str] = {}
    for seg in script["segments"]:
        for i, beat in enumerate(seg.get("beats") or [], 1):
            text = " ".join(str(beat.get("say") or "").split())
            if not text:
                continue
            bid = f"{seg['id']}.{i}"
            name = f"{bid}.wav"
            # A beat names a role from the script's `voices` map (default: narrator). A role is a
            # voice name or {voice, rate, pitch}; the beat may override rate and pitch.
            role = voices.get(beat.get("voice") or "narrator", beat.get("voice")) or a.voice
            if isinstance(role, str):
                role = {"voice": role}
            voice = role.get("voice", a.voice)
            rate = beat.get("rate") or role.get("rate") or a.rate
            pitch = beat.get("pitch") or role.get("pitch") or "+0Hz"
            seconds[bid] = round(voice_segment(text, voice, rate, a.out / name, cache, pitch), 3)
            files[bid] = name
            print(f"  {bid}: {seconds[bid]:.1f}s")
    (a.out / "durations.json").write_text(json.dumps(
        {"voice": a.voice, "rate": a.rate, "seconds": seconds, "files": files}, indent=2))
    print(f"  total narration {sum(seconds.values()):.1f}s -> {a.out / 'durations.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
