"""Premium look for tutorial videos (CHG-1133): framed window, automatic camera, refined
highlights and pointer, and a finished sound mix.

Used by ``tutorial_compose.py --style premium``. Works from the same timeline as the plain
renderer, but draws each frame differently:

* **Framing:** the app sits in a rounded window with a soft shadow on a brand background,
  rather than filling the frame edge to edge.
* **Camera:** a slow, spring-damped virtual camera with one framing per segment. It takes in
  everything the segment points at, zooms only when that helps (gently), and moves only
  between segments. It crops from the 2x screenshots, so close-ups stay sharp.
* **Highlights:** a light dim plus desaturation outside the highlight, a rounded outline with
  a soft glow, and a short scale-in.
* **Pointer:** larger, moves on gentle curves with smooth easing, presses on click, and fades
  out when idle.
* **Sound:** narration, synthesized UI clicks and transition whooshes, and a music bed that
  plays at full level (-20 LUFS) before the first and after the last spoken line, drops about
  12 dB while the narration runs and ducks a little further under each line. The voice is
  normalised to -16 LUFS; a limiter caps the peaks. The default
  bed is a procedurally generated placeholder (no licence needed); pass ``--music FILE`` for a
  licensed track.
"""

from __future__ import annotations

import math
import subprocess
import wave
from pathlib import Path
from typing import Optional

import numpy as np
from PIL import Image, ImageChops, ImageDraw, ImageFilter, ImageOps

# Output frame and window geometry (pixels of the output frame).
OW, OH = 1920, 1080
APP_W, APP_H = 1920, 1080                     # app viewport in CSS px
WIN_SCALE = 0.86
WW, WH = int(OW * WIN_SCALE), int(OH * WIN_SCALE)
WX, WY = (OW - WW) // 2, int((OH - WH) / 2) + 6
RADIUS = 22
ACCENT = (240, 132, 0)
BG_TOP, BG_BOTTOM = (246, 247, 242), (226, 234, 228)
ARC_COLOURS = [(246, 184, 0), (240, 132, 0), (229, 83, 26)]


def smootherstep(x: float) -> float:
    x = min(1.0, max(0.0, x))
    return x * x * x * (x * (x * 6 - 15) + 10)


# ---------------------------------------------------------------- static layers
def make_background() -> Image.Image:
    """Soft vertical gradient in light brand tones with blurred brand-colour glows in two corners."""
    g = np.linspace(0, 1, OH)[:, None, None]
    top, bot = np.array(BG_TOP)[None, None, :], np.array(BG_BOTTOM)[None, None, :]
    arr = (top * (1 - g) + bot * g).repeat(OW, axis=1).astype(np.uint8)
    bg = Image.fromarray(arr, "RGB").convert("RGBA")
    # Soft, out-of-focus brand glows in two corners (no hard shapes to peek out behind the window).
    glow = Image.new("RGBA", (OW, OH), (0, 0, 0, 0))
    d = ImageDraw.Draw(glow)
    for (cx, cy, r, col, a) in ((OW + 60, OH + 40, 520, (240, 132, 0), 60), (-80, -60, 460, (65, 125, 70), 40),
                                 (OW - 260, OH + 120, 300, (246, 184, 0), 55)):
        d.ellipse((cx - r, cy - r, cx + r, cy + r), fill=col + (a,))
    bg.alpha_composite(glow.filter(ImageFilter.GaussianBlur(160)))
    return bg


def make_window_mask() -> Image.Image:
    m = Image.new("L", (WW, WH), 0)
    ImageDraw.Draw(m).rounded_rectangle((0, 0, WW - 1, WH - 1), radius=RADIUS, fill=255)
    return m


def make_shadow() -> Image.Image:
    """Drop shadow for the window: two blurred layers (tight and wide), slightly offset down."""
    sh = Image.new("RGBA", (OW, OH), (0, 0, 0, 0))
    for blur, alpha, dy in ((60, 70, 26), (16, 55, 8)):
        layer = Image.new("RGBA", (OW, OH), (0, 0, 0, 0))
        ImageDraw.Draw(layer).rounded_rectangle((WX, WY + dy, WX + WW, WY + WH + dy), radius=RADIUS, fill=(20, 30, 25, alpha))
        sh.alpha_composite(layer.filter(ImageFilter.GaussianBlur(blur)))
    return sh


def make_cursor(scale: float = 1.35) -> Image.Image:
    """macOS-style arrow: white fill, dark outline, soft shadow."""
    s = 4
    pts = [(0, 0), (0, 34), (9, 26), (15, 40), (21, 37), (15, 24), (27, 24)]
    pts = [(x * s + 10, y * s + 10) for x, y in pts]
    big = Image.new("RGBA", (150, 200), (0, 0, 0, 0))
    sh = Image.new("RGBA", big.size, (0, 0, 0, 0))
    ImageDraw.Draw(sh).polygon([(x + 5, y + 8) for x, y in pts], fill=(0, 0, 0, 110))
    big.alpha_composite(sh.filter(ImageFilter.GaussianBlur(7)))
    ImageDraw.Draw(big).polygon(pts, fill=(255, 255, 255, 255), outline=(25, 25, 25, 255), width=6)
    w = int(150 * scale / 4 * 1.1)
    return big.resize((w, int(w * 200 / 150)), Image.LANCZOS)


# ---------------------------------------------------------------- camera
class Camera:
    """Critically damped spring following a target (cx, cy, scale) in app CSS px."""

    def __init__(self, omega: float = 2.0):
        self.state = np.array([APP_W / 2, APP_H / 2, 1.0])
        self.vel = np.zeros(3)
        self.omega = omega

    def step(self, target: tuple[float, float, float], dt: float) -> tuple[float, float, float]:
        w = self.omega
        x, v = self.state, self.vel
        tgt = np.array(target)
        acc = w * w * (tgt - x) - 2 * w * v
        v = v + acc * dt
        x = x + v * dt
        self.state, self.vel = x, v
        return clamp_view(*x)


def clamp_view(cx: float, cy: float, s: float) -> tuple[float, float, float]:
    s = max(1.0, s)
    hw, hh = APP_W / (2 * s), APP_H / (2 * s)
    return (min(max(cx, hw), APP_W - hw), min(max(cy, hh), APP_H - hh), s)


def frame_for_box(box: dict, fill_w: float = 0.6, fill_h: float = 0.5, max_s: float = 2.8) -> tuple[float, float, float]:
    """Camera that frames a box so it takes up about fill_w of the width or fill_h of the height."""
    s = min(APP_W * fill_w / max(box["width"], 1), APP_H * fill_h / max(box["height"], 1), max_s)
    s = max(1.0, s)
    return box["x"] + box["width"] / 2, box["y"] + box["height"] / 2, s


def _union(boxes: list[dict]) -> dict:
    x0 = min(b["x"] for b in boxes); y0 = min(b["y"] for b in boxes)
    x1 = max(b["x"] + b["width"] for b in boxes); y1 = max(b["y"] + b["height"] for b in boxes)
    return {"x": x0, "y": y0, "width": x1 - x0, "height": y1 - y0}


def camera_targets(tl, fps: int) -> list[tuple[float, float, float]]:
    """One calm framing per segment (target per output frame).

    Each segment is framed once: the camera takes in everything the segment points at
    (highlights, pointer destinations, an explicit zoom) and holds that framing for the
    whole segment. It zooms only when that adds clarity, and gently (at most 1.6x; an
    explicit zoom such as the legend may go to 2.4x). It moves only between segments,
    so viewers aren't pulled around on every click.
    """
    n = int(math.ceil(tl.total * fps))
    wide = (APP_W / 2, APP_H / 2, 1.0)
    # Segment windows from the beat list ("s03.2" -> "s03").
    segs: dict[str, list[float]] = {}
    for b in tl.beats:
        sid = b["id"].split(".")[0]
        w = segs.setdefault(sid, [b["start"], b["start"] + b["length"]])
        w[1] = b["start"] + b["length"]
    plans = []
    for sid, (t0, t1) in segs.items():
        if sid in getattr(tl, "wide_segments", set()):
            # camera: wide (script segment option): the segment's targets are far apart or start at an
            # edge the camera would reach late, so keep the whole screen in view.
            plans.append((t0, t1, wide))
            continue
        inside = lambda a, z=None: t0 - 0.05 <= a <= t1
        zoom = next((z for z in tl.zooms if inside(z.t0) and z.scale > 1.04 and z.t1 - z.t0 > 3), None)
        if zoom:
            fx, fy, fs = frame_for_box(zoom.box, 0.55, 0.45, 2.4)
            plans.append((t0, t1, (fx, fy, max(min(zoom.scale, 2.4), fs))))
            continue
        boxes = [sp.box for sp in tl.spots if inside(sp.t0)]
        boxes += [{"x": m.p1[0] - 160, "y": m.p1[1] - 110, "width": 320, "height": 220} for m in tl.moves if inside(m.t0)]
        if not boxes:
            plans.append((t0, t1, wide))
            continue
        u = _union(boxes)
        s = min(APP_W * 0.8 / max(u["width"], 1), APP_H * 0.75 / max(u["height"], 1), 1.6)
        plans.append((t0, t1, wide if s < 1.2 else clamp_view(u["x"] + u["width"] / 2, u["y"] + u["height"] / 2, s)))
    out = []
    for i in range(n):
        t = i / fps
        tgt = wide
        for t0, t1, p in plans:
            # Start moving a little before the segment so the framing has settled as it begins.
            if t0 - 0.6 <= t <= t1:
                tgt = p
        out.append(tgt)
    return out


ASSETS = Path(__file__).resolve().parents[2] / "docs" / "tutorials" / "assets"
BRAND_LOGOS = (ASSETS / "irt_logo.png", ASSETS / "resilience_actions_logo.png")


def make_brand_card(logo_h: int = 38) -> Optional[Image.Image]:
    """Logo card for the top right of the frame (CHG-1165, user choice 'C1').

    A white card with 10 px corners and a faint shadow holds the IRT mark, a thin divider and
    the Resilience Actions logo, each ``logo_h`` px tall. Returns the card with its shadow
    (RGBA), or None when a logo file is missing.
    """
    if not all(f.exists() for f in BRAND_LOGOS):
        return None
    logos = []
    for f in BRAND_LOGOS:
        im = Image.open(f).convert("RGBA")
        im = im.crop(im.getbbox())
        logos.append(im.resize((round(im.width * logo_h / im.height), logo_h), Image.LANCZOS))
    gap, px, py, rad, sh = 18, 22, 9, 10, 10
    w = logos[0].width + 2 * gap + 1 + logos[1].width + 2 * px
    h = logo_h + 2 * py
    card = Image.new("RGBA", (w + 2 * sh, h + 2 * sh + 3), (0, 0, 0, 0))
    shadow = Image.new("RGBA", card.size, (0, 0, 0, 0))
    ImageDraw.Draw(shadow).rounded_rectangle((sh, sh + 3, sh + w, sh + h + 3), radius=rad, fill=(0, 0, 0, 38))
    card.alpha_composite(shadow.filter(ImageFilter.GaussianBlur(6)))
    d = ImageDraw.Draw(card)
    d.rounded_rectangle((sh, sh, sh + w, sh + h), radius=rad, fill=(255, 255, 255, 238))
    x = sh + px
    card.alpha_composite(logos[0], (x, sh + py))
    x += logos[0].width + gap
    d.line([(x, sh + py + 5), (x, sh + py + logo_h - 5)], fill=(90, 100, 95, 110), width=1)
    card.alpha_composite(logos[1], (x + gap + 1, sh + py))
    return card


# ---------------------------------------------------------------- renderer
class PremiumRenderer:
    """Draws premium frames; ``render(i)`` must be called with increasing frame indices."""

    def __init__(self, shots_dir: Path, tl, dpr: float, fps: int, brand: bool = True):
        self.dir, self.tl, self.dpr, self.fps = shots_dir, tl, dpr, fps
        self._full: dict[str, Image.Image] = {}
        self.bg = make_background()
        self.bg.alpha_composite(make_shadow())
        self.mask = make_window_mask()
        self.cursor = make_cursor()
        self.cam = Camera()
        self.targets = camera_targets(tl, fps)
        self.view = (APP_W / 2, APP_H / 2, 1.0)
        # Logo card, right-aligned with the window and centred in the margin above it; it fades
        # in as the intro card gives way to the app.
        self.brand = make_brand_card() if brand else None
        if self.brand is not None:
            sh = 10
            self.brand_at = (WX + WW - (self.brand.width - sh), WY // 2 - (self.brand.height - 3) // 2)
        self.brand_from = max(0.0, getattr(tl, "cursor_from", 0.0) - 1.0)

    def full(self, name: str) -> Image.Image:
        if name not in self._full:
            if len(self._full) > 8:
                self._full.pop(next(iter(self._full)))
            self._full[name] = Image.open(self.dir / name).convert("RGB")
        return self._full[name]

    def base_at(self, t: float):
        cur, prev, alpha = None, None, 1.0
        for c in self.tl.changes:
            if c.t > t:
                break
            if c.shot != cur:
                prev, cur = cur, c.shot
                fade = min(c.fade, 0.2) if c.fade > 0 else 0
                alpha = 1.0 if fade <= 0 else min(1.0, (t - c.t) / fade)
        return cur, prev, alpha

    def crop(self, name: str, view) -> Image.Image:
        cx, cy, s = view
        vw, vh = APP_W / s, APP_H / s
        x0, y0 = cx - vw / 2, cy - vh / 2
        box = tuple(int(round(v * self.dpr)) for v in (x0, y0, x0 + vw, y0 + vh))
        return self.full(name).crop(box).resize((WW, WH), Image.LANCZOS if s > 1.05 else Image.BILINEAR)

    def to_win(self, x: float, y: float) -> tuple[float, float]:
        cx, cy, s = self.view
        return ((x - (cx - APP_W / (2 * s))) * s * WW / APP_W, (y - (cy - APP_H / (2 * s))) * s * WH / APP_H)

    def cursor_state(self, t: float):
        """Position (app px) and opacity: curved, eased paths; fades out when idle."""
        moves = self.tl.moves
        if not moves or t < self.tl.cursor_from:
            return None, 0.0
        pos = moves[0].p0
        last_end, next_start = -1e9, 1e9
        for m in moves:
            if m.t0 <= t <= m.t1:
                k = smootherstep((t - m.t0) / (m.t1 - m.t0))
                (x0, y0), (x1, y1) = m.p0, m.p1
                dx, dy = x1 - x0, y1 - y0
                mx, my = (x0 + x1) / 2 - dy * 0.12, (y0 + y1) / 2 + dx * 0.12  # bend the path
                x = (1 - k) ** 2 * x0 + 2 * (1 - k) * k * mx + k * k * x1
                y = (1 - k) ** 2 * y0 + 2 * (1 - k) * k * my + k * k * y1
                return (x, y), 1.0
            if m.t1 < t:
                pos, last_end = m.p1, m.t1
            elif m.t0 > t and next_start == 1e9:
                next_start = m.t0
        idle = t - last_end
        alpha = 1.0
        if idle > 2.2:
            alpha = max(0.0, 1 - (idle - 2.2) / 0.4)
        if next_start - t < 0.45:
            alpha = max(alpha, 1 - (next_start - t) / 0.45)
        return pos, alpha

    def render(self, i: int) -> Image.Image:
        t = i / self.fps
        self.view = self.cam.step(self.targets[min(i, len(self.targets) - 1)], 1 / self.fps)
        cur, prev, a = self.base_at(t)
        win = self.crop(cur, self.view)
        if prev and a < 1:
            win = Image.blend(self.crop(prev, self.view), win, smootherstep(a))
        win = win.convert("RGBA")

        for sp in self.tl.spots:
            if sp.t0 <= t <= sp.t1:
                k = smootherstep(min(1.0, (t - sp.t0) / 0.28, (sp.t1 - t) / 0.22))
                b = sp.box
                if sp.box_from:
                    # Follow the target as it changes size: closed box before the click, then grow
                    # into the open box over 0.45 s, in step with the screen change.
                    u = smootherstep(min(1.0, max(0.0, (t - sp.t_change) / 0.45)))
                    b = {key: sp.box_from[key] + (sp.box[key] - sp.box_from[key]) * u
                         for key in ("x", "y", "width", "height")}
                pad = 3 + 8 * (1 - k)
                x0, y0 = self.to_win(b["x"] - pad, b["y"] - pad)
                x1, y1 = self.to_win(b["x"] + b["width"] + pad, b["y"] + b["height"] + pad)
                if x1 - x0 < 2 or y1 - y0 < 2:
                    continue
                # Pillow refuses a corner radius larger than half the box (tiny boxes mid-zoom).
                rad = int(max(1, min(14, (x1 - x0) / 2 - 1, (y1 - y0) / 2 - 1)))
                hole = Image.new("L", (WW, WH), 0)
                ImageDraw.Draw(hole).rounded_rectangle((x0, y0, x1, y1), radius=rad, fill=255)
                muted = ImageOps.grayscale(win.convert("RGB")).convert("RGBA")
                muted = Image.blend(win, muted, 0.22 * k)
                muted = ImageChops.multiply(muted, Image.new("RGBA", (WW, WH), (int(255 - 26 * k),) * 3 + (255,)))
                win = Image.composite(win, muted, hole)
                glow = Image.new("RGBA", (WW, WH), (0, 0, 0, 0))
                ImageDraw.Draw(glow).rounded_rectangle((x0, y0, x1, y1), radius=rad, outline=ACCENT + (int(170 * k),), width=8)
                win.alpha_composite(glow.filter(ImageFilter.GaussianBlur(7)))
                ImageDraw.Draw(win).rounded_rectangle((x0, y0, x1, y1), radius=rad, outline=ACCENT + (int(255 * k),), width=3)

        d = ImageDraw.Draw(win)
        for r in self.tl.ripples:
            dt = t - r.t
            if 0 <= dt <= 0.45:
                k = dt / 0.45
                px, py = self.to_win(*r.p)
                rad = 8 + 30 * smootherstep(k)
                d.ellipse((px - rad, py - rad, px + rad, py + rad), outline=(255, 255, 255, int(220 * (1 - k))), width=4)
                d.ellipse((px - rad - 2, py - rad - 2, px + rad + 2, py + rad + 2), outline=ACCENT + (int(160 * (1 - k)),), width=2)

        pos, alpha = self.cursor_state(t)
        if pos and alpha > 0.01:
            press = any(0 <= t - r.t <= 0.14 for r in self.tl.ripples)
            cur_img = self.cursor if not press else self.cursor.resize((int(self.cursor.width * 0.86), int(self.cursor.height * 0.86)), Image.LANCZOS)
            if alpha < 1:
                cur_img = cur_img.copy()
                cur_img.putalpha(cur_img.getchannel("A").point(lambda v: int(v * alpha)))
            px, py = self.to_win(*pos)
            win.alpha_composite(cur_img, (int(px) - 8, int(py) - 8)) if 0 <= px < WW and 0 <= py < WH else None

        frame = self.bg.copy()
        frame.paste(win, (WX, WY), self.mask)
        if self.brand is not None and t >= self.brand_from:
            k = smootherstep(min(1.0, (t - self.brand_from) / 0.6))
            card = self.brand
            if k < 1:
                card = card.copy()
                card.putalpha(card.getchannel("A").point(lambda v: int(v * k)))
            frame.alpha_composite(card, self.brand_at)
        return frame.convert("RGB")


# ---------------------------------------------------------------- sound
SR = 48000


def _write_wav(path: Path, x: np.ndarray) -> None:
    x = np.clip(x, -1, 1)
    with wave.open(str(path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(SR)
        w.writeframes((x * 32767).astype("<i2").tobytes())


def synth_click() -> np.ndarray:
    """Soft UI tick: a short filtered transient."""
    n = int(SR * 0.05)
    t = np.arange(n) / SR
    tone = np.sin(2 * np.pi * 2300 * t) * np.exp(-t * 140) + 0.5 * np.sin(2 * np.pi * 1200 * t) * np.exp(-t * 90)
    return 0.35 * tone


def synth_whoosh(dur: float = 0.55) -> np.ndarray:
    """Airy transition: band-limited noise with a rising-then-falling envelope."""
    n = int(SR * dur)
    rng = np.random.default_rng(3)
    noise = rng.standard_normal(n)
    out = np.zeros(n)
    a = 0.0
    for i in range(n):  # one-pole low-pass whose cutoff sweeps up
        c = 0.02 + 0.25 * (i / n)
        a += c * (noise[i] - a)
        out[i] = a
    env = np.sin(np.pi * np.linspace(0, 1, n)) ** 2
    return 0.25 * out * env / (np.abs(out).max() + 1e-9)


def synth_pad(seconds: float) -> np.ndarray:
    """Placeholder music bed: slow, warm major-seventh chords with gentle movement (no licence needed)."""
    chords = [[261.63, 329.63, 392.0, 493.88], [220.0, 261.63, 329.63, 392.0],
              [174.61, 220.0, 261.63, 329.63], [196.0, 246.94, 293.66, 392.0]]
    n = int(SR * seconds)
    t = np.arange(n) / SR
    out = np.zeros(n)
    span = 4.0
    for k in range(int(math.ceil(seconds / span)) + 1):
        f = chords[k % 4]
        a0, a1 = int(k * span * SR), int(min(n, (k * span + span + 1.5) * SR))
        if a0 >= n:
            break
        tt = t[a0:a1] - k * span
        env = np.minimum(1, tt / 1.2) * np.clip((span + 1.5 - tt) / 1.5, 0, 1)
        for j, hz in enumerate(f):
            out[a0:a1] += env * (np.sin(2 * np.pi * hz * tt) + 0.35 * np.sin(2 * np.pi * 2 * hz * tt + j)
                                 + 0.12 * np.sin(2 * np.pi * 4 * hz * tt + 2 * j)) / 6
    lfo = 0.85 + 0.15 * np.sin(2 * np.pi * 0.07 * t)
    return 0.6 * out * lfo / (np.abs(out).max() + 1e-9)


def build_mix(tl, voice_wav: Optional[Path], out_dir: Path, ffmpeg: str, music: Optional[Path] = None,
              seg_starts: Optional[list[float]] = None) -> Path:
    """Mix narration, clicks, whooshes and a ducked music bed; normalise to -16 LUFS / -1.5 dBTP."""
    n = int(SR * tl.total)
    sfx = np.zeros(n)
    click = synth_click()
    for r in tl.ripples:
        a = int(r.t * SR)
        sfx[a:a + len(click)] += click[: max(0, min(len(click), n - a))]
    wh = synth_whoosh()
    for s in seg_starts or []:
        a = max(0, int((s - 0.25) * SR))
        sfx[a:a + len(wh)] += wh[: max(0, min(len(wh), n - a))]
    sfx_path, pad_path = out_dir / "sfx.wav", out_dir / "music_bed.wav"
    _write_wav(sfx_path, sfx)
    if music is None:
        _write_wav(pad_path, synth_pad(tl.total))
        music = pad_path
    mix = out_dir / "mix.wav"
    spoken = [b for b in tl.beats if b.get("voice_s", 0) > 0]
    v0 = min((b["voice_at"] for b in spoken), default=0.0)
    v1 = max((b["voice_at"] + b["voice_s"] for b in spoken), default=tl.total)
    voice = ["-i", str(voice_wav)] if voice_wav else ["-f", "lavfi", "-t", f"{tl.total:.2f}", "-i", f"anullsrc=r={SR}:cl=mono"]
    fc = (
        "[0:a]aresample=48000,aformat=channel_layouts=mono,asplit=2[v][vkey];"
        # Voice to -16 LUFS first, so the bed's level is set relative to a known voice level.
        "[v]loudnorm=I=-16:TP=-2:LRA=11[vn];"
        # Bed: normalise to -20 LUFS on its own (full level for intro and outro), then hold it
        # about 12 dB lower while the narration runs (1 s ramps), and duck about 3-4 dB more under
        # each spoken line. (Was -18 LUFS / 8 dB; judged a bit loud, 2026-12-11.)
        f"[1:a]aresample=48000,aformat=channel_layouts=mono,atrim=0:{tl.total:.2f},loudnorm=I=-20:TP=-3:LRA=9,"
        # Carve room for the voice: a gentle dip in the speech-presence band.
        "equalizer=f=2500:t=q:w=1.2:g=-4,"
        f"volume='1-0.75*clip((t-{v0 - 1.0:.2f})/1,0,1)*clip(({v1 + 1.0:.2f}-t)/1,0,1)':eval=frame,"
        "afade=t=in:d=1.0,afade=t=out:st=" + f"{max(0, tl.total - 2.5):.2f}" + ":d=2.5[m];"
        # Release 400 ms (was 800): a cloned voice's room noise stops the instant the line ends, and a
        # slow music recovery left an audible dip after each line (2026-12-11).
        "[m][vkey]sidechaincompress=threshold=0.05:ratio=2:knee=4:attack=80:release=400,asplit=2[md][mstem];"
        "[2:a]aresample=48000,volume=-10dB[s];"
        # Room tone: faint low-passed brown noise at about -54 LUFS while the narration runs, so the
        # gaps between lines are never dead silence after a voice that carries room sound.
        f"anoisesrc=d={tl.total:.2f}:c=brown:r=48000:a=0.5,lowpass=f=900,loudnorm=I=-54:TP=-9,aresample=48000,aformat=channel_layouts=mono,"
        f"volume='clip((t-{v0 - 1.0:.2f})/1,0,1)*clip(({v1 + 1.0:.2f}-t)/1,0,1)':eval=frame[rt];"
        "[vn][md][s][rt]amix=inputs=4:normalize=0:duration=first,alimiter=limit=0.84:level=disabled[out]"
    )
    subprocess.run([ffmpeg, "-y", "-loglevel", "error", *voice, "-stream_loop", "-1", "-i", str(music), "-i", str(sfx_path),
                    "-filter_complex", fc, "-map", "[out]", "-ar", "48000", str(mix),
                    "-map", "[mstem]", "-ar", "48000", str(out_dir / "music_stem_ducked.wav")], check=True)
    return mix
