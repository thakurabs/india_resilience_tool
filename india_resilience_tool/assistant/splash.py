"""The Ask IRT splash for the CLI chat (CHG-1195): a white "Ask" beside the IRT logo, drawn as a hologram.

The word and the logo are drawn together at the logo's resolution and reduced to terminal half-blocks (two image
pixels per character cell), so the word's capital has the height and baseline of the logo's "IRT". Logo pixels are
snapped to the logo's own flat colours, so edges stay clean. A light sweeps down the image for a few seconds in the
terminal's alternate screen, then a still copy is printed above the chat.

Shown only by ``cli.py`` for ``--chat`` in a colour terminal; any failure here is ignored (never blocks the chat).

CHG-1198, settling into a backdrop: in the "Ask IRT" Windows Terminal profile (``tools/runs/install_ask_irt_terminal.ps1``)
the window's background image is the same picture (``assets/ask_irt_backdrop.png``, from ``write_backdrop``), shown
faint. With ``backdrop=True`` the animation is drawn at the backdrop's size, fades down to the backdrop's brightness
and leaves the alternate screen, so the picture appears to settle into the background; no still copy is printed.
"""

from __future__ import annotations

import math
import random
import time
from functools import lru_cache
from pathlib import Path
from typing import Optional

from rich.align import Align
from rich.console import Console, Group
from rich.live import Live
from rich.text import Text

LOGO = Path(__file__).with_name("assets") / "irt_logo_horizontal.png"
WORD = "Ask"
WORD_COLOUR = (245, 245, 245)
SUBTITLE = "India Resilience Tool · climate hazard assistant"
SUBTITLE_STYLE = "italic rgb(105,105,115)"
ROWS = 16  # terminal rows of the image at full size; fewer in a narrow window
BACKDROP = Path(__file__).with_name("assets") / "ask_irt_backdrop.png"
#: The backdrop picture spans this share of the window's width (``write_backdrop`` pads the image to match), and the
#: profile shows it at this opacity; the animation ends at the same size and brightness.
BACKDROP_WIDTH_SHARE = 0.6
BACKDROP_OPACITY = 0.2
FONTS = ("C:/Windows/Fonts/arialbd.ttf", "C:/Windows/Fonts/segoeuib.ttf",
         "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", "DejaVuSans-Bold.ttf")

Colour = tuple[int, int, int]
Cell = tuple[str, Optional[Colour], Optional[Colour]]  # glyph, its colour, the colour of the lower half


def _palette(image, count: int = 16) -> list[Colour]:
    """The logo's flat colours: frequent and not a pale edge colour."""
    colours = image.getcolors(1 << 20) or []
    total = image.width * image.height
    inked = [(n, c) for n, c in colours if min(c) < 150 and n > total * 0.002]
    return [c for _, c in sorted(inked, reverse=True)[:count]]


def _font(size: int):
    from PIL import ImageFont
    for path in FONTS:
        try:
            return ImageFont.truetype(path, size)
        except OSError:
            continue
    return ImageFont.load_default(size=size)


@lru_cache(maxsize=8)
def banner_cells(rows: int = ROWS, logo: Path = LOGO, word: str = WORD) -> tuple[tuple[Cell, ...], ...]:
    """``word`` and the logo as half-block cells, ``rows`` terminal rows high."""
    from PIL import Image, ImageDraw
    image = Image.open(logo).convert("RGBA")
    flat = Image.new("RGBA", image.size, (255, 255, 255, 255))
    flat.alpha_composite(image)
    flat = flat.convert("RGB")
    palette = _palette(flat)
    px = flat.load()
    # The logo's letters: the ink right of the first all-white column after the symbol.
    blank = [all(min(px[x, y]) > 230 for y in range(flat.height)) for x in range(flat.width)]
    gap = next(x for x in range(flat.width // 3, flat.width) if blank[x])
    letters = next(x for x in range(gap, flat.width) if not blank[x])
    ink_rows = [y for y in range(flat.height) if any(min(px[x, y]) < 200 for x in range(letters, flat.width, 2))]
    cap_top, cap_bottom = min(ink_rows), max(ink_rows)
    # The word: its capital as tall as the logo's capitals, on their baseline, on its own layer (white is the
    # logo's background).
    font = _font(100)
    cap = font.getbbox(word[0])
    font = _font(int(100 * (cap_bottom - cap_top) / (cap[3] - cap[1])))
    cap, box = font.getbbox(word[0]), font.getbbox(word)
    offset = box[2] - box[0] + int((cap_bottom - cap_top) * 0.45)
    canvas = Image.new("RGB", (offset + flat.width, flat.height), (255, 255, 255))
    canvas.paste(flat, (offset, 0))
    mask = Image.new("L", canvas.size, 0)
    ImageDraw.Draw(mask).text((-box[0], cap_bottom - cap[3]), word, font=font, fill=255)
    height = rows * 2
    width = round(canvas.width * height / canvas.height)
    small = canvas.resize((width, height), Image.LANCZOS).load()
    word_ink = mask.resize((width, height), Image.LANCZOS).load()

    def ink(x: int, y: int) -> Optional[Colour]:
        if word_ink[x, y] >= 110:
            return WORD_COLOUR
        pixel = small[x, y]
        if min(pixel) > 185:
            return None

        def misfit(colour: Colour) -> float:
            # An edge pixel is a logo colour mixed with white: the best colour with the best mix explains it.
            d = [255 - c for c in colour]
            q = [255 - v for v in pixel]
            mix = max(0.0, min(1.0, sum(a * b for a, b in zip(d, q)) / max(1, sum(a * a for a in d))))
            return sum((b - mix * a) ** 2 for a, b in zip(d, q))
        return min(palette, key=misfit)

    out = []
    for y in range(0, height, 2):
        line: list[Cell] = []
        for x in range(width):
            top, bottom = ink(x, y), ink(x, y + 1)
            if top:
                line.append(("▀", top, bottom))
            elif bottom:
                line.append(("▄", bottom, None))
            else:
                line.append((" ", None, None))
        out.append(tuple(line))
    return tuple(out)


def _rgb(colour: Colour) -> str:
    return "rgb({},{},{})".format(*(max(0, min(255, int(c))) for c in colour))


def frame(cells: tuple[tuple[Cell, ...], ...], t: float = 0.0, still: bool = True,
          rng: Optional[random.Random] = None, fade: float = 1.0, subtitle: bool = True) -> Group:
    """One frame: a light sweeping down the image, a slow shimmer and a little flicker (none when ``still``).

    ``fade`` scales every colour towards black (1 = full colour), for settling into the backdrop.
    """
    rng = rng or random.Random(7)
    scan = (t * 9) % (len(cells) + 8) - 4
    lines = []
    for y, row in enumerate(cells):
        near = 0.0 if still else max(0.0, 1 - abs(y - scan) / 1.5)
        line = Text()
        for x, (glyph, top, bottom) in enumerate(row):
            if top is None:
                line.append(" ")
                continue
            lift = 0.0 if still else 90 * near + 20 * math.sin(x / 6 - t * 3)
            style = _rgb(tuple((c + lift) * fade for c in top))
            if bottom is not None:
                style += " on " + _rgb(tuple((c + lift) * fade for c in bottom))
            line.append("░" if not still and rng.random() < 0.01 else glyph, style=style)
        lines.append(line)
    width = max(len(r) for r in cells)
    if subtitle:
        lines += [Text(""), Text(SUBTITLE.center(width), style=SUBTITLE_STYLE)]
    return Group(*lines)


def fitted_cells(console: Console, backdrop: bool = False) -> tuple[tuple[Cell, ...], ...]:
    """The largest image that fits: at most ``ROWS`` rows and the window's width, or with ``backdrop`` about the
    backdrop's share of the width (and the window's height), so the animation ends where the backdrop sits."""
    width = console.size.width * BACKDROP_WIDTH_SHARE if backdrop else console.size.width - 4
    rows = ROWS * 3 if backdrop else ROWS
    rows = min(rows, max(6, console.size.height - 4)) if backdrop else rows
    cells = banner_cells(rows)
    while rows > 6 and len(cells[0]) > width:
        rows -= 1
        cells = banner_cells(rows)
    return cells


def play(console: Console, seconds: float = 3.0, backdrop: bool = False, settle: float = 1.0) -> None:
    """Animate the splash centred in the window. Ctrl+C ends the animation early.

    Without ``backdrop`` a still copy is printed above the chat. With ``backdrop`` (the "Ask IRT" terminal profile,
    CHG-1198) the picture fades over ``settle`` seconds to the backdrop's brightness and the screen clears onto the
    backdrop, which shows the same picture.
    """
    try:
        cells = fitted_cells(console, backdrop)
    except Exception:  # no Pillow, no logo, an unreadable font: the chat starts without the splash
        return
    rng = random.Random(7)

    def centred(t: float, still: bool, fade: float = 1.0, subtitle: bool = True) -> Align:
        return Align.center(frame(cells, t, still, rng, fade, subtitle), vertical="middle",
                            height=max(1, console.size.height - 1))

    if seconds > 0:
        start = time.perf_counter()
        try:
            with Live(centred(0.0, False), console=console, refresh_per_second=24, screen=True) as live:
                while (t := time.perf_counter() - start) < seconds:
                    live.update(centred(t, False))
                    time.sleep(1 / 24)
                if backdrop:
                    began = time.perf_counter()
                    while (u := (time.perf_counter() - began) / max(settle, 0.01)) < 1:
                        eased = 1 - (1 - u) ** 2
                        live.update(centred(seconds + u, True, 1 - (1 - BACKDROP_OPACITY) * eased, subtitle=False))
                        time.sleep(1 / 24)
        except KeyboardInterrupt:
            pass
    if not backdrop:
        console.print(Align.center(frame(cells)))


def write_backdrop(path: Path = BACKDROP, width: int = 3200, aspect: float = 16 / 9) -> Path:
    """Write the backdrop picture for the "Ask IRT" terminal profile (CHG-1198): the splash picture (white "Ask" and
    the logo) on a transparent canvas of the window's usual shape, ``BACKDROP_WIDTH_SHARE`` of its width, with faint
    scan lines. The terminal scales it to the window ("uniform") and shows it at ``BACKDROP_OPACITY``."""
    from PIL import Image, ImageChops, ImageDraw
    logo = Image.open(LOGO).convert("RGBA")
    flat = Image.new("RGBA", logo.size, (255, 255, 255, 255))
    flat.alpha_composite(logo)
    px = flat.convert("RGB").load()
    blank = [all(min(px[x, y]) > 230 for y in range(logo.height)) for x in range(logo.width)]
    gap = next(x for x in range(logo.width // 3, logo.width) if blank[x])
    letters = next(x for x in range(gap, logo.width) if not blank[x])
    ink_rows = [y for y in range(logo.height) if any(min(px[x, y]) < 200 for x in range(letters, logo.width, 2))]
    cap_top, cap_bottom = min(ink_rows), max(ink_rows)
    font = _font(100)
    cap = font.getbbox(WORD[0])
    font = _font(int(100 * (cap_bottom - cap_top) / (cap[3] - cap[1])))
    cap, box = font.getbbox(WORD[0]), font.getbbox(WORD)
    offset = box[2] - box[0] + int((cap_bottom - cap_top) * 0.45)
    banner = Image.new("RGBA", (offset + logo.width, logo.height), (0, 0, 0, 0))
    ImageDraw.Draw(banner).text((-box[0], cap_bottom - cap[3]), WORD, font=font, fill=(*WORD_COLOUR, 255))
    banner.alpha_composite(logo, (offset, 0))
    lines = Image.new("L", banner.size, 255)
    draw = ImageDraw.Draw(lines)
    for y in range(0, banner.height, 6):
        draw.line([(0, y), (banner.width, y)], fill=150, width=2)
    r, g, b, a = banner.split()
    banner = Image.merge("RGBA", (r, g, b, ImageChops.multiply(a, lines)))
    target = int(width * BACKDROP_WIDTH_SHARE)
    banner = banner.resize((target, round(banner.height * target / banner.width)), Image.LANCZOS)
    canvas = Image.new("RGBA", (width, round(width / aspect)), (0, 0, 0, 0))
    canvas.alpha_composite(banner, ((canvas.width - banner.width) // 2, (canvas.height - banner.height) // 2))
    path.parent.mkdir(parents=True, exist_ok=True)
    canvas.save(path)
    return path


if __name__ == "__main__":  # python -m india_resilience_tool.assistant.splash [--write-backdrop]
    import sys
    if "--write-backdrop" in sys.argv:
        print(write_backdrop())
    else:
        play(Console(highlight=False), backdrop="--backdrop" in sys.argv)
