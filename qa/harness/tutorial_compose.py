"""Tutorial compositor (CHG-1123): turns a recorder capture into a narrated video.

Reads ``capture.json`` and the screenshots written by ``tutorial-recorder.mjs`` and
builds every output frame: crossfades between settled states, a pointer that moves
smoothly to each target, click ripples, segment highlights (spotlight) and zoom-ins
cropped from the 2x screenshots. Timing is narration-first: each segment lasts at least
as long as its narration audio plus its hold, and the segment's actions are spread
across that window.

Narration durations come from ``--audio-dir`` (``durations.json`` written by the TTS
step, one WAV per segment). Without it, durations are estimated at 140 words a minute
and the result is a silent draft.

Encoding: with a full ffmpeg (``--ffmpeg``, or ``ffmpeg`` on PATH) the output is H.264
MP4 with the narration muxed in and soft subtitles. Without one, it falls back to
Playwright's bundled ffmpeg, which can only write silent VP8 WebM (draft quality).

Usage::

    python3 qa/harness/tutorial_compose.py <capture_dir> [--audio-dir DIR] [--ffmpeg PATH]
        [--fps 30] [--out FILE] [--burn-subtitles] [--style premium [--music FILE]]
        [--only s02,s03] [--no-intro]

``--style premium`` (CHG-1133, ``tutorial_premium.py``) frames the app in a window on a brand
background, adds an automatic camera, refined highlights and pointer, tighter pacing, and a
sound mix (clicks, whooshes, ducked music bed, -16 LUFS).

Outputs, in ``<capture_dir>``: the video, ``subtitles.srt``, ``timeline.json``, and
``narration.wav`` when audio is given.
"""

from __future__ import annotations

import argparse
import io
import json
import math
import re
import shutil
import subprocess
import sys
import wave
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from PIL import Image, ImageDraw, ImageFilter

W, H = 1920, 1080
WPM = 140.0
LEAD = 0.35            # quiet before the first beat of a segment
BEAT_LEAD = 0.12       # quiet before each later beat
BEAT_TAIL = 0.3        # pause after each beat's voice
SEG_GAP = 0.35         # extra pause between segments
TURN_GAP = 1.0         # minimum silence when the speaker changes (teacher <-> learner), user ask 2026-12-11
DRIFT_SCALE = 1.03     # gentle centred zoom on static beats (drift: true)
INTRO_S = 4.2          # intro card on screen
INTRO_FADE = 0.7       # crossfade from intro card into the app
MOVE_S = 0.75          # pointer travel time to a target
AFTER_CLICK_S = 0.55   # pause after a click before the next action
XFADE_S = 0.28         # crossfade between screenshots
ZOOM_EASE_S = 0.8
ACCENT = (240, 132, 0)  # logo orange, used for spotlight outline and click ripple


# ---------------------------------------------------------------- timeline model
@dataclass
class Change:
    """The picture switches to ``shot`` at time ``t`` (crossfading over ``fade`` s)."""

    t: float
    shot: str
    fade: float = XFADE_S


@dataclass
class Move:
    """Pointer travels from ``p0`` to ``p1`` between ``t0`` and ``t1``."""

    t0: float
    t1: float
    p0: tuple[float, float]
    p1: tuple[float, float]


@dataclass
class Ripple:
    t: float
    p: tuple[float, float]


@dataclass
class Spot:
    t0: float
    t1: float
    box: dict
    box_from: Optional[dict] = None   # box before the beat's actions (a closed panel); grows into ``box``
    t_change: float = 0.0             # when the outline starts to grow: as the click lands


@dataclass
class Zoom:
    t0: float
    t1: float
    box: dict
    scale: float
    ease_s: float = 0.8   # time to ease in and out; a drift uses half its length


@dataclass
class Timeline:
    changes: list[Change] = field(default_factory=list)
    moves: list[Move] = field(default_factory=list)
    ripples: list[Ripple] = field(default_factory=list)
    spots: list[Spot] = field(default_factory=list)
    zooms: list[Zoom] = field(default_factory=list)
    beats: list[dict] = field(default_factory=list)
    wide_segments: set = field(default_factory=set)   # segments the premium camera keeps at full view
    cursor_from: float = 0.0
    total: float = 0.0


def ease(x: float) -> float:
    """Smooth ease-in-out on [0, 1]."""
    x = min(1.0, max(0.0, x))
    return x * x * (3 - 2 * x)


def estimate_seconds(text: str) -> float:
    """Narration length estimate when no audio exists yet."""
    words = len(text.split())
    return max(1.5, words / WPM * 60.0)


def event_duration(ev: dict) -> float:
    """Nominal on-screen time an event needs, before slack is spread."""
    k = ev["kind"]
    if k in ("click", "hover"):
        return MOVE_S + AFTER_CLICK_S
    if k == "type_char":
        return float(ev.get("dt", 0.14))
    if k == "state":
        return 0.6
    if k == "wait":
        return float(ev.get("s", 1.0))
    if k == "zoom":
        return float(ev.get("duration", 5.0))
    return 0.5


def _same_box(a: Optional[dict], b: Optional[dict]) -> bool:
    return bool(a and b) and all(abs(a[k] - b[k]) < 2 for k in ("x", "y", "width", "height"))


def build_timeline(cap: dict, durations: dict[str, float]) -> Timeline:
    """Lay out every beat and event on one clock.

    Each beat lasts at least as long as its voice clip (plus lead-in, a short pause and
    its ``hold``), or as long as its actions need, whichever is longer. Actions start
    ``act_after`` seconds into the beat, so the pointer moves while the voice names the
    target. A highlight lives exactly as long as its beat; consecutive beats that point
    at the same thing share one highlight.

    Args:
        cap: the recorder's capture.json (segments of beats).
        durations: voice seconds per beat id (measured or estimated).

    Returns:
        The full timeline.
    """
    tl = Timeline()
    t = 0.0
    first_beat = cap["segments"][0]["beats"][0]
    if cap.get("intro"):
        tl.changes.append(Change(0.0, cap["intro"], 0.0))
        t = INTRO_S
        tl.changes.append(Change(t, cap.get("setup_shot") or first_beat["start_shot"], INTRO_FADE))
        t += INTRO_FADE + 0.4
    tl.cursor_from = t
    cursor = (W * 0.55, H * 0.55)
    prev_role, prev_voice_end = None, -1e9
    for si, seg in enumerate(cap["segments"]):
        if seg.get("camera") == "wide":
            tl.wide_segments.add(seg["id"])
        if si:
            t += SEG_GAP
        seg_start = t
        for bi, beat in enumerate(seg["beats"]):
            voice = durations.get(beat["id"]) or estimate_seconds(beat["say"]) if beat["say"] else 0.0
            lead = LEAD if bi == 0 else BEAT_LEAD
            role = beat.get("voice") or "narrator"
            if voice and prev_role is not None and role != prev_role:
                # Turn-taking: hold the previous screen a little longer so that at least
                # TURN_GAP seconds of quiet separate the two speakers.
                t += max(0.0, prev_voice_end + TURN_GAP - (t + lead))
            events = beat["events"]
            need = sum(event_duration(e) for e in events)
            act0 = float(beat.get("act_after", 0.2))
            length = max(lead + voice + BEAT_TAIL + float(beat.get("hold", 0.25)), act0 + need + 0.35)
            start = t
            tl.changes.append(Change(start, beat["start_shot"], XFADE_S))
            box = beat.get("spotlight")
            box_from = beat.get("spotlight_from")
            if box and box_from:
                # The outline fits the target before the click, then grows with it as the screen changes.
                clock_c, t_change = start + act0, start + act0
                for ev in events:
                    if ev["kind"] == "click":
                        t_change = clock_c + MOVE_S + 0.12
                        break
                    clock_c += event_duration(ev)
                tl.spots.append(Spot(start + 0.1, start + length, box, box_from, t_change))
            elif box:
                # A box measured after the beat's actions (spotlight_after, or a target that only appears
                # after them) shows once the actions have played out; shown earlier it would sit where the
                # target will be, over something else, while the click or scroll is still happening.
                t_on = start + act0 + need if beat.get("spotlight_after") and events else start + 0.1
                if tl.spots and _same_box(tl.spots[-1].box, box) and tl.spots[-1].t1 >= start - SEG_GAP - 0.01:
                    tl.spots[-1].t1 = start + length
                else:
                    tl.spots.append(Spot(t_on, start + length, box))
            if beat.get("drift") and not events:
                tl.zooms.append(Zoom(start, start + length, {"x": W / 2, "y": H / 2, "width": 1, "height": 1},
                                     DRIFT_SCALE, length / 2))
            clock = start + act0
            pointer = [e for e in events if e["kind"] in ("click", "hover")]
            if box and not pointer and box["width"] < 420 and box["height"] < 180:
                # Rest the pointer just outside the bottom-right corner of the thing being
                # described, so the arrow points at it without covering its text.
                p = (box["x"] + box["width"] + 4, box["y"] + box["height"] + 2)
                tl.moves.append(Move(start + 0.1, start + 0.1 + MOVE_S, cursor, p))
                cursor = p
            for ev in events:
                k = ev["kind"]
                if k in ("click", "hover"):
                    p = (ev["point"]["x"], ev["point"]["y"])
                    tl.moves.append(Move(clock, clock + MOVE_S, cursor, p))
                    cursor = p
                    arrive = clock + MOVE_S
                    if k == "click":
                        tl.ripples.append(Ripple(arrive, p))
                    tl.changes.append(Change(arrive + 0.12, ev["shot"]))
                elif k == "type_char":
                    tl.changes.append(Change(clock, ev["shot"], 0.0))
                elif k == "state":
                    tl.changes.append(Change(clock, ev["shot"]))
                elif k == "zoom":
                    tl.zooms.append(Zoom(clock, clock + float(ev["duration"]), ev["box"], float(ev["scale"])))
                clock += event_duration(ev)
            tl.changes.append(Change(start + length - 0.05, beat["end_shot"], 0.2))
            tl.beats.append({"id": beat["id"], "start": round(start, 3), "voice_at": round(start + lead, 3),
                             "voice_s": round(voice, 3), "length": round(length, 3),
                             "caption": beat.get("caption") or beat["say"]})
            if voice:
                prev_role, prev_voice_end = role, start + lead + voice
            t = start + length
        if seg.get("zoom"):
            tl.zooms.append(Zoom(seg_start + 0.15, t - 0.1, seg["zoom"]["box"], float(seg["zoom"]["scale"])))
    tl.total = t + 1.2
    tl.changes.sort(key=lambda c: c.t)
    tl.moves.sort(key=lambda m: m.t0)
    return tl


# ---------------------------------------------------------------- rendering
class Renderer:
    """Draws frames from the timeline; caches the downscaled screenshots."""

    def __init__(self, shots_dir: Path, tl: Timeline, dpr: float):
        self.dir = shots_dir
        self.tl = tl
        self.dpr = dpr
        self._full: dict[str, Image.Image] = {}
        self._small: dict[str, Image.Image] = {}
        self.cursor_img = self._make_cursor()

    def full(self, name: str) -> Image.Image:
        if name not in self._full:
            if len(self._full) > 6:
                self._full.pop(next(iter(self._full)))
            self._full[name] = Image.open(self.dir / name).convert("RGB")
        return self._full[name]

    def small(self, name: str) -> Image.Image:
        if name not in self._small:
            self._small[name] = self.full(name).resize((W, H), Image.LANCZOS)
        return self._small[name]

    @staticmethod
    def _make_cursor() -> Image.Image:
        """A classic arrow pointer, white with a dark outline and soft shadow, at 2x then reduced."""
        s = 2
        pts = [(0, 0), (0, 34), (9, 26), (15, 40), (21, 37), (15, 24), (27, 24)]
        pts = [(x * s + 6, y * s + 6) for x, y in pts]
        im = Image.new("RGBA", (80, 104), (0, 0, 0, 0))
        sh = Image.new("RGBA", im.size, (0, 0, 0, 0))
        ImageDraw.Draw(sh).polygon([(x + 3, y + 4) for x, y in pts], fill=(0, 0, 0, 90))
        sh = sh.filter(ImageFilter.GaussianBlur(3))
        im.alpha_composite(sh)
        d = ImageDraw.Draw(im)
        d.polygon(pts, fill=(255, 255, 255, 255), outline=(20, 20, 20, 255), width=3)
        return im.resize((40, 52), Image.LANCZOS)

    # -- picture state at time t
    def base_at(self, t: float) -> tuple[str, Optional[str], float]:
        """Return (current shot, previous shot, blend 0..1 toward current)."""
        cur, prev, alpha = None, None, 1.0
        for c in self.tl.changes:
            if c.t > t:
                break
            if c.shot != cur:
                prev, cur = cur, c.shot
                alpha = 1.0 if c.fade <= 0 else min(1.0, (t - c.t) / c.fade)
        return cur, prev, alpha

    def zoom_at(self, t: float) -> tuple[float, float, float]:
        """Return (scale, centre x, centre y) in CSS pixels for the zoom active at t."""
        for z in self.tl.zooms:
            if z.t0 <= t <= z.t1:
                if t < z.t0 + z.ease_s:
                    k = ease((t - z.t0) / z.ease_s)
                elif t > z.t1 - z.ease_s:
                    k = ease((z.t1 - t) / z.ease_s)
                else:
                    k = 1.0
                s = 1.0 + (z.scale - 1.0) * k
                cx = z.box["x"] + z.box["width"] / 2
                cy = z.box["y"] + z.box["height"] / 2
                half_w, half_h = W / (2 * z.scale), H / (2 * z.scale)
                cx = min(max(cx, half_w), W - half_w)
                cy = min(max(cy, half_h), H - half_h)
                return s, W / 2 + (cx - W / 2) * k, H / 2 + (cy - H / 2) * k
        return 1.0, W / 2, H / 2

    def cursor_at(self, t: float) -> Optional[tuple[float, float]]:
        if t < self.tl.cursor_from:
            return None
        pos = (W * 0.55, H * 0.55)
        for m in self.tl.moves:
            if t < m.t0:
                break
            if t <= m.t1:
                k = ease((t - m.t0) / (m.t1 - m.t0))
                return (m.p0[0] + (m.p1[0] - m.p0[0]) * k, m.p0[1] + (m.p1[1] - m.p0[1]) * k)
            pos = m.p1
        return pos

    def frame_key(self, t: float) -> tuple:
        cur, prev, a = self.base_at(t)
        z = self.zoom_at(t)
        c = self.cursor_at(t)
        rip = tuple(round(t - r.t, 2) for r in self.tl.ripples if 0 <= t - r.t <= 0.5)
        spot = tuple(round(min(1.0, (t - s.t0) / 0.3, (s.t1 - t) / 0.3), 2)
                     for s in self.tl.spots if s.t0 <= t <= s.t1)
        return (cur, prev if a < 1 else None, round(a, 2), tuple(round(v, 1) for v in z),
                tuple(round(v, 1) for v in c) if c else None, rip, spot)

    def picture(self, name: str, z: tuple[float, float, float]) -> Image.Image:
        s, cx, cy = z
        if s <= 1.0001:
            return self.small(name)
        src = self.full(name)
        w, h = W / s, H / s
        x0, y0 = cx - w / 2, cy - h / 2
        box = tuple(int(round(v * self.dpr)) for v in (x0, y0, x0 + w, y0 + h))
        return src.crop(box).resize((W, H), Image.LANCZOS)

    def render(self, t: float) -> Image.Image:
        cur, prev, a = self.base_at(t)
        z = self.zoom_at(t)
        img = self.picture(cur, z)
        if prev and a < 1.0:
            img = Image.blend(self.picture(prev, z), img, ease(a))
        else:
            img = img.copy()
        s, cx, cy = z

        def tx(x: float, y: float) -> tuple[float, float]:
            return ((x - cx) * s + W / 2, (y - cy) * s + H / 2)

        over = Image.new("RGBA", (W, H), (0, 0, 0, 0))
        d = ImageDraw.Draw(over)
        for sp in self.tl.spots:
            if sp.t0 <= t <= sp.t1:
                k = ease(min(1.0, (t - sp.t0) / 0.3, (sp.t1 - t) / 0.3))
                b = sp.box
                pad = 8
                x0, y0 = tx(b["x"] - pad, b["y"] - pad)
                x1, y1 = tx(b["x"] + b["width"] + pad, b["y"] + b["height"] + pad)
                dim = Image.new("RGBA", (W, H), (15, 20, 25, int(95 * k)))
                hole = Image.new("L", (W, H), 255)
                ImageDraw.Draw(hole).rounded_rectangle((x0, y0, x1, y1), radius=12, fill=0)
                over.paste(dim, (0, 0), hole)
                d.rounded_rectangle((x0, y0, x1, y1), radius=12, outline=ACCENT + (int(255 * k),), width=4)
        for r in self.tl.ripples:
            dt = t - r.t
            if 0 <= dt <= 0.5:
                k = dt / 0.5
                px, py = tx(*r.p)
                rad = 10 + 34 * ease(k)
                d.ellipse((px - rad, py - rad, px + rad, py + rad), outline=ACCENT + (int(230 * (1 - k)),), width=5)
        img = img.convert("RGBA")
        img.alpha_composite(over)
        c = self.cursor_at(t)
        if c:
            px, py = tx(*c)
            img.alpha_composite(self.cursor_img, (int(px) - 3, int(py) - 3))
        return img.convert("RGB")


# ---------------------------------------------------------------- outputs
def _wrap2(text: str, width: int = 44) -> str:
    """Wrap a cue to at most two balanced lines."""
    if len(text) <= width:
        return text
    mid = len(text) // 2
    cands = [i for i, c in enumerate(text) if c == " "]
    if not cands:
        return text
    cut = min(cands, key=lambda i: abs(i - mid))
    return text[:cut] + "\n" + text[cut + 1:]


def _split_caption(text: str, limit: int = 84) -> list[str]:
    """Split a long caption at the clause boundary nearest its middle, recursively."""
    text = " ".join(text.split())
    if len(text) <= limit:
        return [text]
    mid = len(text) // 2
    marks = [m.end() for m in re.finditer(r"[,;:.!?]\s", text)]
    if not marks:
        marks = [m.start() for m in re.finditer(r"\s", text)]
    cut = min(marks, key=lambda i: abs(i - mid))
    return _split_caption(text[:cut].strip(), limit) + _split_caption(text[cut:].strip(), limit)


def write_srt(tl: Timeline, path: Path) -> None:
    """Subtitles: one cue per beat (split at a clause if long), timed to the beat's voice."""

    def ts(x: float) -> str:
        ms = int(round(x * 1000))
        return f"{ms // 3600000:02d}:{ms // 60000 % 60:02d}:{ms // 1000 % 60:02d},{ms % 1000:03d}"

    cues: list[tuple[float, float, str]] = []
    for b in tl.beats:
        if not b["caption"]:
            continue
        parts = _split_caption(b["caption"])
        total = sum(len(p) for p in parts) or 1
        t = b["voice_at"]
        span = max(b["voice_s"], 1.2)
        for p in parts:
            dur = span * len(p) / total
            cues.append((t, t + max(dur, 1.0), p))
            t += dur
    with path.open("w", encoding="utf-8") as f:
        for i, (a, b, text) in enumerate(cues, 1):
            nxt = cues[i][0] if i < len(cues) else b
            f.write(f"{i}\n{ts(a)} --> {ts(min(b + 0.25, nxt))}\n{_wrap2(text)}\n\n")


def build_narration_wav(tl: Timeline, audio_dir: Path, out: Path) -> None:
    """Place each beat's WAV at its voice time on one silent track (all WAVs must share a format)."""
    index = json.loads((audio_dir / "durations.json").read_text())
    params = None
    frames: bytearray = bytearray()
    for seg in tl.beats:
        if seg["id"] not in index["files"]:
            continue  # beat with no narration
        f = audio_dir / index["files"][seg["id"]]
        with wave.open(str(f), "rb") as w:
            if params is None:
                params = w.getparams()
                bpf = params.sampwidth * params.nchannels
            elif (w.getframerate(), w.getsampwidth(), w.getnchannels()) != (params.framerate, params.sampwidth, params.nchannels):
                raise ValueError(f"{f} has a different audio format from the first segment")
            data = w.readframes(w.getnframes())
        at = int(seg["voice_at"] * params.framerate) * bpf
        if len(frames) < at:
            frames.extend(b"\x00" * (at - len(frames)))
        frames[at:at + len(data)] = data
    end = int(tl.total * params.framerate) * bpf
    frames.extend(b"\x00" * max(0, end - len(frames)))
    with wave.open(str(out), "wb") as w:
        w.setparams(params)
        w.writeframes(bytes(frames))


def find_ffmpeg(explicit: Optional[str]) -> tuple[str, bool]:
    """Return (path, full) where full means H.264/AAC capable; else Playwright's VP8-only build."""
    cand = explicit or shutil.which("ffmpeg")
    if cand:
        enc = subprocess.run([cand, "-hide_banner", "-encoders"], capture_output=True, text=True).stdout
        if "libx264" in enc:
            return cand, True
    pw = sorted(Path.home().glob(".cache/ms-playwright/ffmpeg-*/ffmpeg-linux"))
    if pw:
        return str(pw[-1]), False
    raise SystemExit("no ffmpeg found (pass --ffmpeg)")


def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("capture_dir", type=Path)
    ap.add_argument("--audio-dir", type=Path)
    ap.add_argument("--ffmpeg")
    ap.add_argument("--fps", type=int, default=30)
    ap.add_argument("--out", type=Path)
    ap.add_argument("--burn-subtitles", action="store_true")
    ap.add_argument("--until", type=float, help="render only the first N seconds (preview)")
    ap.add_argument("--style", choices=["plain", "premium"], default="plain",
                    help="premium: framed window, automatic camera, refined highlights/pointer, finished sound mix")
    ap.add_argument("--only", help="comma-separated segment ids to render (e.g. s02,s03), for look tests")
    ap.add_argument("--no-intro", action="store_true", help="skip the intro card")
    ap.add_argument("--no-brand", action="store_true", help="premium: leave out the IRT and Resilience Actions logo card (top right)")
    ap.add_argument("--music", type=Path, help="licensed music bed for --style premium (default: synthesized placeholder)")
    a = ap.parse_args(argv)

    cap_path = a.capture_dir / "capture.json"
    try:
        cap = json.loads(cap_path.read_text())
    except OSError as e:
        print(f"cannot read {cap_path}: {e}", file=sys.stderr)
        return 2
    if not cap.get("segments") or not cap["segments"][0].get("beats"):
        print(f"capture has no beats to render (failures: {cap.get('failures')})", file=sys.stderr)
        return 1
    if cap.get("failures"):
        print(f"warning: capture has failed beats: {cap['failures']}", file=sys.stderr)
    # Speaker roles come from the script (older captures don't record them); used for TURN_GAP.
    try:
        import yaml
        script = yaml.safe_load(Path(cap["script"]).read_text(encoding="utf-8"))
        roles = {f"{sg['id']}.{i}": b.get("voice") or "narrator"
                 for sg in script["segments"] for i, b in enumerate(sg.get("beats") or [], 1)}
        for sg in cap["segments"]:
            for b in sg["beats"]:
                b.setdefault("voice", roles.get(b["id"], "narrator"))
        # Segment options read from the script (older captures don't carry them): camera: wide.
        seg_opts = {sg["id"]: sg for sg in script["segments"]}
        for sg in cap["segments"]:
            if seg_opts.get(sg["id"], {}).get("camera"):
                sg["camera"] = seg_opts[sg["id"]]["camera"]
    except (OSError, KeyError, TypeError, ImportError) as e:
        print(f"warning: no speaker roles from the script ({e}); no turn gaps", file=sys.stderr)

    if a.only:
        keep = set(a.only.split(","))
        cap["segments"] = [sg for sg in cap["segments"] if sg["id"] in keep]
        if not cap["segments"]:
            print(f"--only matched no segments: {a.only}", file=sys.stderr)
            return 2
        cap["setup_shot"] = cap["segments"][0]["beats"][0]["start_shot"]
    if a.no_intro:
        cap["intro"] = None
    premium = a.style == "premium"
    if premium:
        # Tighter pacing: shorter pauses between beats and segments (dead air read as amateur).
        global LEAD, BEAT_LEAD, BEAT_TAIL, SEG_GAP
        LEAD, BEAT_LEAD, BEAT_TAIL, SEG_GAP = 0.25, 0.06, 0.15, 0.25

    durations: dict[str, float] = {}
    if a.audio_dir:
        durations = json.loads((a.audio_dir / "durations.json").read_text())["seconds"]
    tl = build_timeline(cap, durations)
    end = min(tl.total, a.until) if a.until else tl.total

    ffmpeg, full = find_ffmpeg(a.ffmpeg)
    suffix = "_premium" if premium else ""
    out = a.out or a.capture_dir / (f"{cap['id']}{suffix}.mp4" if full else f"{cap['id']}_silent_draft.webm")
    if premium and not full:
        print("--style premium needs a full ffmpeg (H.264 + AAC)", file=sys.stderr)
        return 2
    write_srt(tl, a.capture_dir / "subtitles.srt")
    (a.capture_dir / "timeline.json").write_text(json.dumps({"total_s": tl.total, "beats": tl.beats}, indent=2))

    video_tmp = out if not full else out.with_suffix(".video.mp4")
    if full:
        cmd = [ffmpeg, "-y", "-loglevel", "error", "-f", "rawvideo", "-pix_fmt", "rgb24", "-s", f"{W}x{H}",
               "-r", str(a.fps), "-i", "pipe:0", "-c:v", "libx264", "-preset", "slow", "-crf", "16",
               "-pix_fmt", "yuv420p", "-movflags", "+faststart", str(video_tmp)]
    else:
        cmd = [ffmpeg, "-y", "-loglevel", "error", "-f", "image2pipe", "-c:v", "mjpeg", "-r", str(a.fps), "-i", "pipe:0",
               "-c:v", "libvpx", "-b:v", "8M", "-qmin", "4", "-qmax", "30", "-pix_fmt", "yuv420p", str(video_tmp)]
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE)
    if premium:
        from tutorial_premium import PremiumRenderer  # same folder; imported only when needed
        pr = PremiumRenderer(a.capture_dir / "shots", tl, float(cap.get("dpr", 2)), a.fps, brand=not a.no_brand)
    else:
        r = Renderer(a.capture_dir / "shots", tl, float(cap.get("dpr", 2)))
    n = int(math.ceil(end * a.fps))
    last_key, last_bytes = None, b""
    for i in range(n):
        t = i / a.fps
        if premium:
            proc.stdin.write(pr.render(i).tobytes())
            if i % (a.fps * 10) == 0:
                print(f"  {t:6.1f}s / {end:.1f}s", flush=True)
            continue
        key = r.frame_key(t)
        if key != last_key:
            img = r.render(t)
            if full:
                last_bytes = img.tobytes()
            else:
                buf = io.BytesIO()
                img.save(buf, "JPEG", quality=94)
                last_bytes = buf.getvalue()
            last_key = key
        proc.stdin.write(last_bytes)
        if i % (a.fps * 10) == 0:
            print(f"  {t:6.1f}s / {end:.1f}s", flush=True)
    proc.stdin.close()
    if proc.wait() != 0:
        print("ffmpeg failed", file=sys.stderr)
        return 1

    if full:
        inputs = ["-i", str(video_tmp)]
        maps = ["-map", "0:v"]
        wav = None
        if a.audio_dir:
            wav = a.capture_dir / "narration.wav"
            build_narration_wav(tl, a.audio_dir, wav)
        if premium:
            from tutorial_premium import build_mix
            seg_starts, seen = [], set()
            for b in tl.beats:
                sid = b["id"].split(".")[0]
                if sid not in seen:
                    seen.add(sid)
                    seg_starts.append(b["start"])
            wav = build_mix(tl, wav, a.capture_dir, ffmpeg, a.music, seg_starts[1:])
        if wav:
            inputs += ["-i", str(wav)]
            maps += ["-map", "1:a"]
        srt = a.capture_dir / "subtitles.srt"
        vf = ["-c:v", "copy"]
        if a.burn_subtitles:
            vf = ["-vf", f"subtitles={srt}:force_style='Fontsize=22,MarginV=40'", "-c:v", "libx264", "-crf", "16"]
        else:
            inputs += ["-i", str(srt)]
            maps += ["-map", f"{len(inputs) // 2 - 1}:s", "-c:s", "mov_text"]
        subprocess.run([ffmpeg, "-y", "-loglevel", "error", *inputs, *maps, *vf, "-c:a", "aac", "-b:a", "192k",
                        "-movflags", "+faststart", str(out)], check=True)
        video_tmp.unlink(missing_ok=True)
    print(f"\n  Video: {out}  ({end:.1f}s{'' if full else ', silent VP8 draft'})")
    print(f"  Subtitles: {a.capture_dir / 'subtitles.srt'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
