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

**Cloned voices (CHG-1135).** ``--clone ROLE=REF.wav`` voices every beat of that role with
Qwen3-TTS (``Qwen/Qwen3-TTS-12Hz-1.7B-Base``, Apache-2.0, local GPU; nothing is uploaded),
cloned from a reference clip of a consenting speaker (see ``qa/voices/README.md``). The
clip's word-for-word transcript must sit beside it as ``REF.txt``. Run with the GPU venv::

    qa/.venv-tts/bin/python qa/harness/tutorial_tts.py <script.yaml> --out <dir> \
        --clone narrator=qa/voices/refs/<teacher>.wav --clone learner=qa/voices/refs/<learner>.wav

**Best of N (CHG-1137).** Each cloned line is generated ``--takes`` times (default 4, temperature
0.7) and every take is checked: Whisper must hear the script word for word (number style,
contractions and US/UK spelling aside), and a yes/no or echo question ("The baseline?") must
rise at the end. If no take passes, another batch is generated with a new seed (up to 3). Among
the passing takes, the one closest to the speaker's own pace in the reference clip is kept.
Takes are never time-stretched: forcing a pace distorted the voices (user review 2026-12-11).
A line where no take passes is kept as the least-bad take and flagged.

**Sentences and ranking (CHG-1139).** Lines are voiced sentence by sentence and joined with a
short natural pause (about 0.4 s); the clones rush through multi-sentence lines otherwise.
Among passing takes, each is ranked on likeness to the speaker (ECAPA speaker embeddings),
predicted naturalness (UTMOS22, a 1-5 automatic stand-in for listener ratings) and closeness
to the speaker's own pace; the best mean rank is kept. Per-take results go to ``<out>/takes.json``.
``--clone ROLE=STATEMENTS.wav,QUESTIONS.wav`` clones lines ending in "?" from a clip of the
speaker reading questions, so the intonation starts from the right place.

Each kept clip is lightly denoised, trimmed (the tail only once nearly silent, so the room echo
dies away), faded and levelled to -20 LUFS. Minimal mode (user 2026-12-11) leaves the delivery
alone: whole lines, the model's own sampling settings and no noise reduction, keeping only the
best-of-N selection, trims, fades and levelling. Minimal is the default since 2026-12-12 (user
choice after comparing both on video 1); ``--standard`` restores the older processing. A beat's ``take: "SEED:rRtK"`` keeps that cached take, chosen by ear (CHG-1161). ``--seed`` fixes sampling; takes are cached by
(model, reference audio hash, reference text, seed, temperature, takes, text).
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
QWEN_MODEL = "Qwen/Qwen3-TTS-12Hz-1.7B-Base"


WH_WORDS = {"what", "why", "how", "where", "when", "which", "who", "whose", "whom"}
LEAD_INS = {"and", "so", "okay", "oh", "but", "then", "hmm", "wait", "well"}
PACE_BAND = (110.0, 210.0)   # reported only; takes are never time-stretched (stretching distorted voices, 2026-12-11)
SHORT_BAND = (90.0, 240.0)   # short lines: duration is dominated by onsets, so a wider band
MAX_ROUNDS = 3               # batches of takes tried before a line is flagged
RISE_ST = 1.0                # semitones the last syllable must rise for a yes/no or echo question
CONTRACTIONS = {"i've": "i have", "i'm": "i am", "you're": "you are", "you've": "you have", "you'll": "you will",
                "we'll": "we will", "it's": "it is", "that's": "that is", "there's": "there is", "what's": "what is",
                "don't": "do not", "can't": "cannot", "isn't": "is not", "didn't": "did not", "i'll": "i will",
                "we're": "we are", "they're": "they are", "here's": "here is", "let's": "let us"}
CONTRACTIONS.update({k.replace("'", ""): v for k, v in list(CONTRACTIONS.items()) if k.replace("'", "") not in
                     {"its", "well", "were", "ill", "lets", "cant"}})   # Whisper sometimes drops the apostrophe
SPELLING = {"colour": "color", "colours": "colors", "coloured": "colored", "grey": "gray", "centre": "center",
            "organisation": "organization", "neighbour": "neighbor", "neighbours": "neighbors", "analyse": "analyze", "analysed": "analyzed"}
NUMBER_WORDS = {"zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten", "eleven",
                "twelve", "thirteen", "fourteen", "fifteen", "sixteen", "seventeen", "eighteen", "nineteen",
                "twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty", "ninety", "hundred",
                "thousand", "percent", "sixteenth", "first", "second", "third"}


def needs_rise(text: str) -> bool:
    """True for a line ending in a yes/no or echo question ("The baseline?"), which should rise.

    Wh-questions ("What do the colours show?") normally fall in English, so they are not checked.
    """
    t = text.strip()
    if not t.endswith("?"):
        return False
    import re
    last = re.split(r"(?<=[.!?])\s+", t)[-1]
    words = [w for w in re.findall(r"[a-z']+", last.lower())]
    while words and words[0] in LEAD_INS:
        words.pop(0)
    return bool(words) and words[0].split("'")[0] not in WH_WORDS


def _norm_tokens(text: str) -> list[str]:
    import re
    text = text.lower().replace("\u2019", "'").replace("-", " ")
    out = []
    for w in re.findall(r"[a-z0-9']+", text):
        w = CONTRACTIONS.get(w, w)
        # UK -ise/-isation vs US -ize/-ization: mapped the same way on both sides, so always safe.
        out.extend(re.sub(r"is(e|ed|es|ing|ation|ations)$", r"iz\1", SPELLING.get(x, x)) for x in w.split())
    return out


def wording_errors(expected: str, heard: str) -> tuple[int, list[str]]:
    """Count real wording differences, ignoring number style, contractions, US/UK spelling and spacing."""
    import difflib
    e, h = _norm_tokens(expected), _norm_tokens(heard)
    errs, diffs = 0, []
    for op, i1, i2, j1, j2 in difflib.SequenceMatcher(a=e, b=h, autojunk=False).get_opcodes():
        if op == "equal":
            continue
        ee, hh = e[i1:i2], h[j1:j2]
        if "".join(ee) == "".join(hh):                       # "my analysis" vs "myanalysis"
            continue
        if (" ".join(ee), " ".join(hh)) in {("it is", "its"), ("let us", "lets")}:   # apostrophe dropped
            continue
        if ee and hh and (any(c.isdigit() for c in "".join(hh)) or all(x in NUMBER_WORDS for x in ee)):
            continue                                          # "thirty" vs "30" (a replacement, never an extra word)
        errs += max(len(ee), len(hh))
        diffs.append(f"'{' '.join(ee)}' -> '{' '.join(hh)}'")
    return errs, diffs


def end_rise_semitones(x, sr: int) -> float:
    """Pitch change (semitones) of the last ~0.35 s of voicing against the 0.7 s before it."""
    import numpy as np
    fr, hop = int(sr * 0.03), int(sr * 0.01)
    f0 = []
    for i in range(0, len(x) - fr, hop):
        s = x[i:i + fr] - x[i:i + fr].mean()
        if np.sqrt((s ** 2).mean()) < 0.015:
            continue
        ac = np.correlate(s, s, "full")[fr - 1:]
        lo, hi = int(sr / 400), int(sr / 70)
        k = lo + int(np.argmax(ac[lo:hi]))
        if ac[k] / (ac[0] + 1e-9) > 0.45:
            f0.append((i / sr, sr / k))
    if len(f0) < 12:
        return 0.0
    t_end = f0[-1][0]
    tail = [f for t, f in f0 if t >= t_end - 0.35]
    body = [f for t, f in f0 if t_end - 1.05 <= t < t_end - 0.35]
    if len(tail) < 4 or len(body) < 4:
        return 0.0
    return float(12 * np.log2(np.median(tail) / np.median(body)))


SENTENCE_PAUSE = {".": 0.38, "?": 0.42, "!": 0.38}   # natural pause after each sentence, seconds


def split_sentences(text: str) -> list[str]:
    """Split a line into sentences ("Okay. And the rest?" -> ["Okay.", "And the rest?"])."""
    import re
    parts = [p.strip() for p in re.split(r"(?<=[.!?])\s+", text.strip()) if p.strip()]
    return parts or [text.strip()]


class TakeJudge:
    """Scores cloned takes.

    Checks: wording (Whisper large-v3-turbo) and, for yes/no or echo questions, a rising end.
    Ranking signals: likeness to the speaker (SpeechBrain ECAPA embeddings, cosine against the
    reference clip), predicted naturalness (UTMOS22 strong, 1-5, via ``tarepan/SpeechMOS``) and
    pace (words a minute over the trimmed clip). All models run locally on the GPU.
    """

    def __init__(self) -> None:
        self._asr = self._ecapa = self._mos = None
        self._ref_emb: dict[str, object] = {}

    def _load_asr(self):
        if self._asr is None:
            import torch
            from transformers import pipeline
            self._asr = pipeline("automatic-speech-recognition", model="openai/whisper-large-v3-turbo",
                                 dtype=torch.float16, device="cuda:0")
        return self._asr

    def _load_ecapa(self):
        if self._ecapa is None:
            from speechbrain.inference.speaker import EncoderClassifier
            self._ecapa = EncoderClassifier.from_hparams(source="speechbrain/spkrec-ecapa-voxceleb",
                                                         savedir=str(Path.home() / ".cache" / "irt-spkrec-ecapa"),
                                                         run_opts={"device": "cuda"})
        return self._ecapa

    def _load_mos(self):
        if self._mos is None:
            import torch
            self._mos = torch.hub.load("tarepan/SpeechMOS:v1.2.0", "utmos22_strong", trust_repo=True).cuda().eval()
        return self._mos

    @staticmethod
    def _read16k(path: Path):
        """Decode any audio or video file to 16 kHz mono float32 with ffmpeg."""
        import numpy as np
        raw = subprocess.run(["ffmpeg", "-v", "error", "-i", str(path), "-vn", "-ac", "1", "-ar", "16000",
                              "-f", "f32le", "-"], capture_output=True, check=True).stdout
        return np.frombuffer(raw, dtype=np.float32).copy()

    def embedding(self, path: Path):
        """L2-normalised ECAPA speaker embedding of an audio file."""
        import torch
        e = self._load_ecapa().encode_batch(torch.from_numpy(self._read16k(path))[None]).squeeze()
        return torch.nn.functional.normalize(e, dim=0)

    def score(self, text: str, wav: Path, ref_wav: Optional[Path] = None) -> dict:
        """Return the checks and ranking signals for one finished take (48 kHz mono WAV)."""
        import torch
        x16 = self._read16k(wav)
        n_words = len(_norm_tokens(text))
        if len(x16) / 16000 > max(25.0, n_words * 1.2):
            # Runaway generation (babble far longer than the sentence): reject without transcribing.
            heard, errs, diffs = "", 99, ["runaway take, too long for the text"]
        else:
            # chunk_length_s lets Whisper transcribe takes longer than its 30 s window (long passages).
            heard = self._load_asr()({"raw": x16, "sampling_rate": 16000}, chunk_length_s=30,
                                     generate_kwargs={"language": "english", "task": "transcribe"})["text"].strip()
            errs, diffs = wording_errors(text, heard)
        secs = len(x16) / 16000
        wpm = 60.0 * n_words / max(secs, 0.1)
        lo, hi = PACE_BAND if n_words >= 5 else SHORT_BAND
        rise = end_rise_semitones(x16, 16000) if needs_rise(text) else None
        with torch.no_grad():
            mos = float(self._load_mos()(torch.from_numpy(x16)[None].cuda(), 16000))
        sim = None
        if ref_wav is not None:
            key = str(ref_wav)
            if key not in self._ref_emb:
                self._ref_emb[key] = self.embedding(ref_wav)
            sim = float(self.embedding(wav) @ self._ref_emb[key])
        return {"heard": heard, "wording_errors": errs, "diffs": diffs, "seconds": round(secs, 2),
                "wpm": round(wpm, 1), "pace_ok": lo <= wpm <= hi, "rise_st": None if rise is None else round(rise, 2),
                "rise_ok": True if rise is None else rise >= RISE_ST, "mos": round(mos, 3),
                "similarity": None if sim is None else round(sim, 3)}


def rank_takes(scored: list[dict], ref_pace: float) -> list[int]:
    """Order take indices best first.

    Takes that pass (word for word, rising where needed) come first. Among them, each take is
    ranked on likeness, naturalness and closeness to the speaker's own pace, and the mean of the
    three ranks decides (rank averaging needs no weights between unlike units).
    """
    idx = list(range(len(scored)))
    def ranks(key, reverse):
        order = sorted(idx, key=lambda i: key(scored[i]), reverse=reverse)
        return {i: r for r, i in enumerate(order)}
    r_sim = ranks(lambda t: t["similarity"] or 0.0, True)
    r_mos = ranks(lambda t: t["mos"], True)
    r_pace = ranks(lambda t: abs(t["wpm"] - ref_pace), False)
    return sorted(idx, key=lambda i: (not scored[i]["passed"], scored[i]["wording_errors"], not scored[i]["rise_ok"],
                                      (r_sim[i] + r_mos[i] + r_pace[i]) / 3))


class QwenCloner:
    """Lazily loaded Qwen3-TTS Base model that voices text in cloned voices.

    Each line is voiced sentence by sentence; each sentence gets ``takes`` candidates per batch
    (up to ``MAX_ROUNDS`` batches until one passes), is scored by :class:`TakeJudge` and the best
    is kept (see :func:`rank_takes`). Sentences are joined with a short natural pause. Nothing
    is time-stretched or pitch-shifted.
    """

    def __init__(self, model: str = QWEN_MODEL, seed: int = 1234, takes: int = 4, temperature: float = 0.7,
                 minimal: bool = False) -> None:
        self.model_name, self.seed, self.takes, self.temperature = model, seed, takes, temperature
        # Minimal mode (user 2026-12-11): leave the model's delivery alone. Whole lines, the model's
        # own sampling settings, no noise reduction on the voice; best-of-N selection still applies.
        self.minimal = minimal
        self._tts = None
        self._prompts: dict[str, object] = {}
        self.judge = TakeJudge()
        self.report: dict[str, dict] = {}

    def _load(self):
        if self._tts is None:
            import torch
            from qwen_tts import Qwen3TTSModel
            self._tts = Qwen3TTSModel.from_pretrained(self.model_name, device_map="cuda:0", dtype=torch.bfloat16)
        return self._tts

    def _prompt(self, ref_wav: Path, ref_text: str):
        if str(ref_wav) not in self._prompts:
            self._prompts[str(ref_wav)] = self._load().create_voice_clone_prompt(ref_audio=str(ref_wav), ref_text=ref_text)
        return self._prompts[str(ref_wav)]

    @staticmethod
    def _ref_text(ref_wav: Path) -> str:
        ref_txt = ref_wav.with_suffix(".txt")
        if not ref_txt.exists():
            raise RuntimeError(f"missing reference transcript {ref_txt}")
        return " ".join(ref_txt.read_text(encoding="utf-8").split())

    def _sentence(self, text: str, ref_wav: Path, out_wav: Path, cache: Path, pick: str | None = None) -> dict:
        """Voice one sentence (best of N) into ``out_wav``; return its report entry.

        ``pick`` ("SEED:rRtK", e.g. "2026:r0t1") keeps that exact take of the batch generated with
        SEED, chosen by ear (CHG-1161), instead of ranking the takes. Still a natural take: nothing
        is edited.
        """
        ref_text = self._ref_text(ref_wav)
        ref_hash = hashlib.sha256(ref_wav.read_bytes()).hexdigest()[:16]
        temp = "model-default" if self.minimal else self.temperature
        seed = int(pick.split(":")[0]) if pick else self.seed
        key = hashlib.sha256(f"{self.model_name}|{ref_hash}|{ref_text}|{seed}|{temp}|"
                             f"{self.takes}|{text}".encode()).hexdigest()[:16]
        sampling = {} if self.minimal else {"temperature": self.temperature, "subtalker_temperature": self.temperature}
        cands: list[tuple[Path, dict]] = []
        if pick:
            take = pick.split(":")[1]
            rnd, k = int(take[1]), int(take[3])
            raw = cache / f"qwen_{key}{'' if rnd == 0 else f'_r{rnd}'}_t{k}.wav"
            if not (raw.exists() and raw.stat().st_size > 1000):
                raise RuntimeError(f"picked take {pick} for {text!r} is not in the cache ({raw.name}); "
                                   "generate that batch first")
            finish_clone_clip(raw, out_wav, denoise=not self.minimal)
            sc = self.judge.score(text, out_wav, ref_wav)
            sc["take"], sc["passed"] = take, sc["wording_errors"] == 0 and sc["rise_ok"]
            return {"text": text, "ref": ref_wav.name, "ref_wpm": round(reference_pace(ref_wav, ref_text), 1),
                    "chosen": take, "picked": pick, "flagged": False, "takes": [sc]}
        for rnd in range(MAX_ROUNDS):
            tag = "" if rnd == 0 else f"_r{rnd}"
            raws = [cache / f"qwen_{key}{tag}_t{k}.wav" for k in range(self.takes)]
            if not all(r.exists() and r.stat().st_size > 1000 for r in raws):
                import soundfile as sf
                import torch
                tts = self._load()
                torch.manual_seed(self.seed + 7919 * rnd)
                torch.cuda.manual_seed_all(self.seed + 7919 * rnd)
                wavs, sr = tts.generate_voice_clone(text=[text] * self.takes, language=["English"] * self.takes,
                                                    voice_clone_prompt=self._prompt(ref_wav, ref_text), **sampling)
                for r, w in zip(raws, wavs):
                    sf.write(str(r), w, sr)
            for k, raw in enumerate(raws):
                cand = out_wav.with_name(f"{out_wav.stem}.r{rnd}t{k}.wav")
                finish_clone_clip(raw, cand, denoise=not self.minimal)
                sc = self.judge.score(text, cand, ref_wav)
                sc["take"] = f"r{rnd}t{k}"
                sc["passed"] = sc["wording_errors"] == 0 and sc["rise_ok"]
                cands.append((cand, sc))
            if any(c[1]["passed"] for c in cands):
                break
        ref_pace = reference_pace(ref_wav, ref_text)
        order = rank_takes([c[1] for c in cands], ref_pace)
        best = cands[order[0]]
        shutil.copyfile(best[0], out_wav)
        for cand, _ in cands:
            cand.unlink(missing_ok=True)
        return {"text": text, "ref": ref_wav.name, "ref_wpm": round(ref_pace, 1), "chosen": best[1]["take"],
                "flagged": not best[1]["passed"], "takes": [c[1] for c in cands]}

    def voice(self, text: str, refs: "Path | tuple[Path, Path]", out_wav: Path, cache: Path, bid: str = "",
              pick: str | None = None) -> float:
        """Voice a line into ``out_wav`` (48 kHz mono s16), sentence by sentence; return seconds.

        ``refs`` is one reference clip, or (statements clip, questions clip): a sentence ending in
        "?" is cloned from the questions clip.

        Raises:
            RuntimeError: when a reference transcript is missing or ffmpeg fails.
        """
        ref_s, ref_q = (refs, refs) if isinstance(refs, Path) else refs
        sentences = [text.strip()] if self.minimal else split_sentences(text)
        parts, reps = [], []
        for j, sent in enumerate(sentences):
            ref = ref_q if sent.rstrip().endswith("?") else ref_s
            part = out_wav.with_name(f"{out_wav.stem}.s{j}.wav")
            reps.append(self._sentence(sent, ref, part, cache, pick if len(sentences) == 1 else None))
            parts.append(part)
        join_sentences(parts, [SENTENCE_PAUSE.get(s.rstrip()[-1], 0.38) for s in sentences], out_wav)
        for part in parts:
            part.unlink(missing_ok=True)
        with wave.open(str(out_wav), "rb") as w:
            secs = w.getnframes() / w.getframerate()
        chosen = [next(t for t in r["takes"] if t["take"] == r["chosen"]) for r in reps]
        self.report[bid or out_wav.stem] = {
            "text": text, "sentences": reps, "flagged": any(r["flagged"] for r in reps),
            "wording_ok": all(c["wording_errors"] == 0 for c in chosen), "rise_ok": chosen[-1]["rise_ok"],
            "rise_st": chosen[-1]["rise_st"], "wpm": round(60.0 * len(_norm_tokens(text)) / max(secs, 0.1), 1),
            "ref_wpm": reps[0]["ref_wpm"], "mos": round(sum(c["mos"] for c in chosen) / len(chosen), 3),
            "similarity": round(sum(c["similarity"] or 0 for c in chosen) / len(chosen), 3),
            "takes_passed": sum(t["passed"] for r in reps for t in r["takes"]),
            "takes_total": sum(len(r["takes"]) for r in reps)}
        return secs


def join_sentences(parts: list[Path], pauses: list[float], out_wav: Path) -> None:
    """Concatenate finished sentence clips with a pause after each (none after the last).

    Raises:
        RuntimeError: when ffmpeg fails.
    """
    if len(parts) == 1:
        shutil.copyfile(parts[0], out_wav)
        return
    inputs, chain = [], ""
    for j, (p, pause) in enumerate(zip(parts, pauses)):
        inputs += ["-i", str(p)]
        pad = f",apad=pad_dur={pause:.2f}" if j < len(parts) - 1 else ""
        chain += f"[{j}:a]aformat=sample_rates=48000:channel_layouts=mono{pad}[a{j}];"
    chain += "".join(f"[a{j}]" for j in range(len(parts))) + f"concat=n={len(parts)}:v=0:a=1[out]"
    r = subprocess.run(["ffmpeg", "-y", "-loglevel", "error", *inputs, "-filter_complex", chain, "-map", "[out]",
                        "-ar", "48000", "-ac", "1", "-sample_fmt", "s16", str(out_wav)], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"ffmpeg failed joining sentences: {r.stderr.strip()[:300]}")


# Line finishing. The clones copy the speaker's room (noise and echo). Cutting a line while that
# room is still audible, then dropping to silence, sounds like the background being muted (heard
# on Sandra's lines, 2026-12-11). So the tail is trimmed only once it is nearly silent (-55 dB)
# and fades out over 350 ms, letting the echo die away; the head is trimmed at -40 dB with a
# 20 ms fade-in. The compositor also lays a faint room tone under the narration.
_HEAD = "silenceremove=start_periods=1:start_threshold=-40dB:start_silence=0.08"
_TAIL = "silenceremove=start_periods=1:start_threshold=-55dB:start_silence=0.12"
FINISH_AF = (f"{_HEAD},areverse,{_TAIL},afade=t=in:d=0.35,areverse,"
             "afade=t=in:d=0.02,loudnorm=I=-20:TP=-2:LRA=11")


def reference_pace(ref_wav: Path, ref_text: str) -> float:
    """Words a minute in the reference clip (the speaker's natural reading pace)."""
    import soundfile as sf
    info = sf.info(str(ref_wav))
    return 60.0 * len(_norm_tokens(ref_text)) / max(info.duration, 0.1)


def finish_clone_clip(raw: Path, out_wav: Path, denoise: bool = True) -> float:
    """Trim, fade and level a raw cloned clip (with light noise reduction unless ``denoise`` is False)
    into ``out_wav`` (48 kHz mono s16); return seconds.

    Raises:
        RuntimeError: when ffmpeg fails.
    """
    af = ("afftdn=nr=10:nf=-50:tn=1," + FINISH_AF) if denoise else FINISH_AF
    r = subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", str(raw), "-af", af, "-ar", "48000",
                        "-ac", "1", "-sample_fmt", "s16", str(out_wav)], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"ffmpeg failed on {raw}: {r.stderr.strip()[:300]}")
    with wave.open(str(out_wav), "rb") as w:
        return w.getnframes() / w.getframerate()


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
    ap.add_argument("--clone", action="append", default=[], metavar="ROLE=REF.wav[,QUESTIONS.wav]",
                    help="voice ROLE with a Qwen3-TTS clone of REF.wav (transcript in REF.txt); an optional "
                         "second clip, read as questions, is used for lines that end in '?'")
    ap.add_argument("--seed", type=int, default=1234, help="sampling seed for cloned voices")
    ap.add_argument("--takes", type=int, default=4, help="cloned takes generated per line; the best is kept")
    ap.add_argument("--temperature", type=float, default=0.7, help="sampling temperature for cloned voices")
    ap.add_argument("--standard", action="store_true",
                    help="the older processing: sentence by sentence, temperature --temperature, light noise "
                         "reduction. The default is minimal (user 2026-12-12): whole lines, the model's own "
                         "sampling, no noise reduction; best-of-N selection and its checks apply in both")
    a = ap.parse_args(argv)

    clones: dict[str, tuple[Path, Path]] = {}
    for c in a.clone:
        role_name, _, refs = c.partition("=")
        parts = [Path(x) for x in refs.split(",") if x]
        if not parts or not all(x.exists() for x in parts):
            print(f"--clone needs ROLE=existing.wav[,questions.wav], got {c!r}", file=sys.stderr)
            return 2
        clones[role_name] = (parts[0], parts[1] if len(parts) > 1 else parts[0])
    cloner = QwenCloner(seed=a.seed, takes=a.takes, temperature=a.temperature, minimal=not a.standard) if clones else None

    for tool in (("ffmpeg",) if clones else ("edge-tts", "ffmpeg")):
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
            role_name = beat.get("voice") or "narrator"
            if cloner and role_name in clones:
                pick = str(beat["take"]) if beat.get("take") else None
                seconds[bid] = round(cloner.voice(text, clones[role_name], a.out / name, cache, bid, pick), 3)
                files[bid] = name
                rep = cloner.report[bid]
                flag = "  FLAGGED: no take passed" if rep["flagged"] else ""
                print(f"  {bid}: {seconds[bid]:.1f}s  {role_name}, {len(rep['sentences'])} sentence(s), "
                      f"{rep['wpm']:.0f} wpm (own {rep['ref_wpm']:.0f}), likeness {rep['similarity']:.2f}, "
                      f"naturalness {rep['mos']:.2f}" + (f", rise {rep['rise_st']:+.1f} st" if rep["rise_st"] is not None else "")
                      + f", {rep['takes_passed']}/{rep['takes_total']} takes passed{flag}")
                continue
            role = voices.get(role_name, beat.get("voice")) or a.voice
            if isinstance(role, str):
                role = {"voice": role}
            voice = role.get("voice", a.voice)
            rate = beat.get("rate") or role.get("rate") or a.rate
            pitch = beat.get("pitch") or role.get("pitch") or "+0Hz"
            seconds[bid] = round(voice_segment(text, voice, rate, a.out / name, cache, pitch), 3)
            files[bid] = name
            print(f"  {bid}: {seconds[bid]:.1f}s")
    (a.out / "durations.json").write_text(json.dumps(
        {"voice": a.voice, "rate": a.rate, "clones": {k: [str(x) for x in v] for k, v in clones.items()},
         "seed": a.seed if clones else None, "seconds": seconds, "files": files}, indent=2))
    if cloner and cloner.report:
        (a.out / "takes.json").write_text(json.dumps(cloner.report, indent=2))
        flagged = [k for k, v in cloner.report.items() if v["flagged"]]
        print(f"  takes report -> {a.out / 'takes.json'}; flagged lines: {', '.join(flagged) or 'none'}")
    print(f"  total narration {sum(seconds.values()):.1f}s -> {a.out / 'durations.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
