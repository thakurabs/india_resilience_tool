"""Generate technical-guidance-note figures as editable SVG.

The figures produced here correspond to selected figure specifications in
``docs/figure_gen_instructions.md``. They are intentionally self-contained SVG
schematics/plots so they can be reviewed and edited without a plotting runtime.
"""

from __future__ import annotations

import argparse
import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from statistics import NormalDist
from typing import Iterable, Sequence
from xml.etree import ElementTree as ET
from xml.sax.saxutils import escape


OUT_DIR = Path(__file__).resolve().parent


COLORS = {
    "ink": "#1f2933",
    "muted": "#52606d",
    "grid": "#d9e2ec",
    "panel": "#f8fafc",
    "source": "#2f80b7",
    "process": "#2b8a7e",
    "hazard": "#c77700",
    "output": "#b8324f",
    "grey": "#8b95a1",
    "light_blue": "#dff0fb",
    "light_teal": "#d9f2ee",
    "light_amber": "#fff2cc",
    "light_rose": "#fde2e7",
}


SVG_NS = "http://www.w3.org/2000/svg"
CROP_PADDING_PX = 16.0
ARROW_MARKER_ALLOWANCE_PX = 14.0
PATH_TOKEN_RE = re.compile(r"[A-Za-z]|[-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?")
POINT_TOKEN_RE = re.compile(r"[-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?")
ROTATE_RE = re.compile(
    r"^rotate\(\s*(?P<angle>[-+]?(?:\d+(?:\.\d*)?|\.\d+))"
    r"(?:[\s,]+(?P<cx>[-+]?(?:\d+(?:\.\d*)?|\.\d+))[\s,]+(?P<cy>[-+]?(?:\d+(?:\.\d*)?|\.\d+)))?\s*\)$"
)


@dataclass(frozen=True)
class Svg:
    width: int = 1200
    height: int = 760

    def wrap(self, body: Iterable[str], title: str, desc: str) -> str:
        body_lines = list(body)
        crop_y, crop_height = _vertical_crop(self.width, self.height, body_lines)
        lines = [
            f'<svg xmlns="{SVG_NS}" width="{self.width}" height="{_fmt_float(crop_height)}" viewBox="0 {_fmt_float(crop_y)} {self.width} {_fmt_float(crop_height)}" role="img" aria-labelledby="title desc">',
            f'<title id="title">{escape(title)}</title>',
            f'<desc id="desc">{escape(desc)}</desc>',
            "<style>",
            "text { font-family: Arial, Helvetica, sans-serif; fill: #1f2933; }",
            ".title { font-size: 26px; font-weight: 700; }",
            ".subtitle { font-size: 15px; fill: #52606d; }",
            ".label { font-size: 18px; font-weight: 700; }",
            ".small { font-size: 16px; fill: #52606d; }",
            ".tiny { font-size: 14px; fill: #52606d; }",
            ".note { font-size: 12px; fill: #3e4c59; font-style: italic; }",
            ".axis { stroke: #52606d; stroke-width: 1.2; }",
            ".gridline { stroke: #d9e2ec; stroke-width: 1; }",
            ".arrow { stroke: #52606d; stroke-width: 2.0; fill: none; marker-end: url(#arrow); }",
            "</style>",
            "<defs>",
            '<marker id="arrow" viewBox="0 0 12 12" refX="10" refY="6" markerWidth="12" markerHeight="12" markerUnits="userSpaceOnUse" orient="auto-start-reverse">',
            '<path d="M 1 1 L 11 6 L 1 11 z" fill="#52606d"/>',
            "</marker>",
            "</defs>",
            f'<rect x="0" y="{_fmt_float(crop_y)}" width="{self.width}" height="{_fmt_float(crop_height)}" fill="white" data-bg="canvas"/>',
            *body_lines,
            "</svg>",
        ]
        return "\n".join(lines) + "\n"


FONT_PX = {"title": 26.0, "subtitle": 15.0, "label": 18.0, "small": 16.0, "tiny": 14.0, "note": 12.0}


@dataclass(frozen=True)
class Bounds:
    left: float
    top: float
    right: float
    bottom: float

    @property
    def width(self) -> float:
        return self.right - self.left

    @property
    def height(self) -> float:
        return self.bottom - self.top

    def expand(self, amount: float) -> "Bounds":
        return Bounds(self.left - amount, self.top - amount, self.right + amount, self.bottom + amount)

    def union(self, other: "Bounds") -> "Bounds":
        return Bounds(
            min(self.left, other.left),
            min(self.top, other.top),
            max(self.right, other.right),
            max(self.bottom, other.bottom),
        )


def _fmt_float(value: float) -> str:
    if abs(value - round(value)) < 1e-6:
        return str(int(round(value)))
    return f"{value:.3f}".rstrip("0").rstrip(".")


def approx_px(content: str, font_px: float, bold: bool = False) -> float:
    return len(content) * font_px * (0.60 if bold else 0.53)


def _parse_points(value: str) -> list[tuple[float, float]]:
    numbers = [float(token.group(0)) for token in POINT_TOKEN_RE.finditer(value)]
    if len(numbers) % 2:
        raise ValueError(f"Expected an even number of point coordinates, got {value!r}")
    return list(zip(numbers[0::2], numbers[1::2]))


def _path_points(d: str) -> list[tuple[float, float]]:
    tokens = [match.group(0) for match in PATH_TOKEN_RE.finditer(d)]
    points: list[tuple[float, float]] = []
    command: str | None = None
    i = 0
    while i < len(tokens):
        token = tokens[i]
        if token.isalpha():
            command = token
            i += 1
            if command in {"Z", "z"}:
                command = None
                continue
        if command not in {"M", "L"}:
            raise ValueError(f"Unsupported SVG path command {command!r}; only absolute M/L paths are supported")
        if i + 1 >= len(tokens) or tokens[i].isalpha() or tokens[i + 1].isalpha():
            raise ValueError(f"Malformed SVG path data for command {command!r}: {d!r}")
        points.append((float(tokens[i]), float(tokens[i + 1])))
        i += 2
        if command == "M":
            command = "L"
    return points


def _bounds_from_points(points: Sequence[tuple[float, float]]) -> Bounds | None:
    if not points:
        return None
    xs = [point[0] for point in points]
    ys = [point[1] for point in points]
    return Bounds(min(xs), min(ys), max(xs), max(ys))


def _class_tokens(node: ET.Element) -> set[str]:
    return set(node.attrib.get("class", "").split())


def _stroke_allowance(node: ET.Element) -> float:
    stroke = node.attrib.get("stroke")
    class_names = _class_tokens(node)
    if "arrow" in class_names:
        width = 2.0
    elif stroke and stroke != "none":
        width = _float_attr(node, "stroke-width", 1.0)
    else:
        width = _float_attr(node, "stroke-width", 0.0)
    allowance = max(width / 2.0, 0.0)
    if "arrow" in class_names or node.attrib.get("marker-end"):
        allowance += ARROW_MARKER_ALLOWANCE_PX
    return allowance


def _apply_transform(bounds: Bounds, transform: str | None) -> Bounds:
    if not transform:
        return bounds
    match = ROTATE_RE.match(transform.strip())
    if not match:
        raise ValueError(f"Unsupported SVG transform {transform!r}; only rotate(...) is supported")
    angle = math.radians(float(match.group("angle")))
    cx = float(match.group("cx")) if match.group("cx") is not None else 0.0
    cy = float(match.group("cy")) if match.group("cy") is not None else 0.0
    sin_a = math.sin(angle)
    cos_a = math.cos(angle)
    corners = [
        (bounds.left, bounds.top),
        (bounds.right, bounds.top),
        (bounds.right, bounds.bottom),
        (bounds.left, bounds.bottom),
    ]
    rotated = []
    for x, y in corners:
        dx = x - cx
        dy = y - cy
        rotated.append((cx + dx * cos_a - dy * sin_a, cy + dx * sin_a + dy * cos_a))
    result = _bounds_from_points(rotated)
    if result is None:  # pragma: no cover - four corners always produce bounds.
        raise ValueError("Could not compute rotated bounds")
    return result


def _text_bounds(node: ET.Element) -> Bounds:
    content = "".join(node.itertext())
    x = _float_attr(node, "x")
    y = _float_attr(node, "y")
    cls = node.attrib.get("class", "small").split()[0]
    font_px = FONT_PX.get(cls, FONT_PX["small"])
    bold = cls in {"title", "label"}
    text_width = approx_px(content, font_px, bold=bold)
    if any(_local_name(child.tag) == "tspan" for child in node):
        text_width *= 1.08
        top = y - 1.20 * font_px
        bottom = y + 0.62 * font_px
    else:
        top = y - 0.86 * font_px
        bottom = y + 0.30 * font_px
    anchor = node.attrib.get("text-anchor", "start")
    left = x - text_width / 2 if anchor == "middle" else x - text_width if anchor == "end" else x
    bounds = Bounds(left, top, left + text_width, bottom)
    return _apply_transform(bounds, node.attrib.get("transform"))


def _element_bounds(node: ET.Element) -> Bounds | None:
    tag = _local_name(node.tag)
    if tag == "rect":
        bounds = Bounds(
            _float_attr(node, "x"),
            _float_attr(node, "y"),
            _float_attr(node, "x") + _float_attr(node, "width"),
            _float_attr(node, "y") + _float_attr(node, "height"),
        )
        return bounds.expand(_stroke_allowance(node))
    if tag == "circle":
        cx = _float_attr(node, "cx")
        cy = _float_attr(node, "cy")
        r = _float_attr(node, "r")
        return Bounds(cx - r, cy - r, cx + r, cy + r).expand(_stroke_allowance(node))
    if tag == "line":
        bounds = _bounds_from_points(
            [
                (_float_attr(node, "x1"), _float_attr(node, "y1")),
                (_float_attr(node, "x2"), _float_attr(node, "y2")),
            ]
        )
        return bounds.expand(_stroke_allowance(node)) if bounds else None
    if tag == "path":
        bounds = _bounds_from_points(_path_points(node.attrib.get("d", "")))
        return bounds.expand(_stroke_allowance(node)) if bounds else None
    if tag in {"polyline", "polygon"}:
        bounds = _bounds_from_points(_parse_points(node.attrib.get("points", "")))
        return bounds.expand(_stroke_allowance(node)) if bounds else None
    if tag == "text":
        return _text_bounds(node)
    return None


def _iter_bounded_nodes(root: ET.Element, *, include_background: bool = False) -> Iterable[ET.Element]:
    def visit(node: ET.Element, skip: bool = False) -> Iterable[ET.Element]:
        tag = _local_name(node.tag)
        skip_here = skip or tag in {"defs", "style"}
        if not skip_here and (include_background or node.attrib.get("data-bg") != "canvas"):
            yield node
        for child in list(node):
            yield from visit(child, skip_here)

    return visit(root)


def _visible_bounds(root: ET.Element, *, include_background: bool = False) -> Bounds | None:
    bounds: Bounds | None = None
    for node in _iter_bounded_nodes(root, include_background=include_background):
        node_bounds = _element_bounds(node)
        if node_bounds is not None:
            bounds = node_bounds if bounds is None else bounds.union(node_bounds)
    return bounds


def _body_root(body: Sequence[str]) -> ET.Element:
    return ET.fromstring(f'<svg xmlns="{SVG_NS}">' + "\n".join(body) + "</svg>")


def _vertical_crop(width: float, height: float, body: Sequence[str]) -> tuple[float, float]:
    del width  # Cropping is intentionally vertical-only.
    bounds = _visible_bounds(_body_root(body))
    if bounds is None:
        return 0.0, height
    crop_y = max(0.0, bounds.top - CROP_PADDING_PX)
    crop_bottom = min(height, bounds.bottom + CROP_PADDING_PX)
    return crop_y, max(1.0, crop_bottom - crop_y)


def wrap_words(content: str, max_px: float, font_px: float, bold: bool = False) -> list[str]:
    words = content.split()
    if not words:
        return [content]
    lines: list[str] = []
    current = words[0]
    for word in words[1:]:
        candidate = f"{current} {word}"
        if approx_px(candidate, font_px, bold) <= max_px:
            current = candidate
        else:
            lines.append(current)
            current = word
    lines.append(current)
    for line_value in lines:
        if approx_px(line_value, font_px, bold) > max_px:
            raise AssertionError(f"Cannot fit text in box: {line_value!r}")
    return lines


def _attrs(attrs: dict[str, str | float] | None = None) -> str:
    if not attrs:
        return ""
    return "".join(f' {key}="{escape(str(value))}"' for key, value in attrs.items())


def text(
    x: float,
    y: float,
    content: str,
    cls: str = "small",
    anchor: str = "start",
    attrs: dict[str, str | float] | None = None,
) -> str:
    return f'<text x="{x:.1f}" y="{y:.1f}" class="{cls}" text-anchor="{anchor}"{_attrs(attrs)}>{escape(content)}</text>'


def math_label(
    x: float,
    y: float,
    tex: str,
    fallback: str | None = None,
    cls: str = "label",
    anchor: str = "middle",
    size: float | None = None,
    display: bool = False,
) -> str:
    """Emit one SVG fallback group plus metadata for HTML KaTeX overlays.

    Internal contract:
    ``<g class="math-label" data-math-tex="..." data-math-x="..."
    data-math-y="..." data-math-anchor="start|middle|end"
    data-math-size="..." data-math-display="0|1">...</g>``.

    ``data-math-x``, ``data-math-y``, and ``data-math-size`` are SVG
    user-space pixels. Standalone SVGs keep the fallback group visible and
    editable; the Read the Docs HTML builder hides only these metadata groups
    after extracting the overlay information.
    """
    if anchor not in {"start", "middle", "end"}:
        raise ValueError(f"Unsupported math anchor: {anchor!r}")
    font_size = FONT_PX.get(cls.split()[0], FONT_PX["small"]) if size is None else size
    # Keep mathematical annotations readable when a figure is expanded.
    font_size = max(14.0, font_size)
    attrs = {
        "class": "math-label",
        "data-math-tex": tex,
        "data-math-x": _fmt_float(x),
        "data-math-y": _fmt_float(y),
        "data-math-anchor": anchor,
        "data-math-size": _fmt_float(font_size),
        "data-math-display": "1" if display else "0",
    }
    fallback_text = fallback if fallback is not None else tex
    return f"<g{_attrs(attrs)}>{text(x, y, fallback_text, cls=cls, anchor=anchor)}</g>"


def formula_quantile_mapping(x: float, y: float, anchor: str = "middle") -> str:
    return math_label(
        x,
        y,
        r"x' = F_{\mathrm{obs}}^{-1}(F_{\mathrm{mod}}(x))",
        "x' = F_obs^-1(F_mod(x))",
        anchor=anchor,
    )


def formula_spi_transform(x: float, y: float, anchor: str = "middle") -> str:
    return math_label(x, y, r"\mathrm{SPI} = \Phi^{-1}(H(x))", "SPI = Phi^-1(H(x))", anchor=anchor)


def formula_area_weighted_average(x: float, y: float) -> str:
    return math_label(
        x,
        y,
        r"\bar{v}_i = \frac{\sum_j a_{ij}v_j}{\sum_j a_{ij}}",
        "vbar_i = sum_j a_ij v_j / sum_j a_ij",
        display=True,
    )


def multiline(
    x: float,
    y: float,
    lines: Iterable[str],
    cls: str = "small",
    line_h: float = 17,
    anchor: str = "start",
) -> list[str]:
    out: list[str] = []
    for i, line in enumerate(lines):
        out.append(text(x, y + i * line_h, line, cls=cls, anchor=anchor))
    return out


def rect(
    x: float,
    y: float,
    w: float,
    h: float,
    fill: str,
    stroke: str,
    stroke_width: float = 1.8,
    radius: int = 0,
    cls: str | None = None,
) -> str:
    class_attr = f' class="{cls}"' if cls else ""
    return (
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{radius}" fill="{fill}" '
        f'stroke="{stroke}" stroke-width="{stroke_width}"{class_attr}/>'
    )


def box(
    x: float,
    y: float,
    w: float,
    h: float,
    fill: str,
    stroke: str,
    label: str,
    sublines: Iterable[str] = (),
    radius: int = 6,
    label_tex: str | None = None,
) -> list[str]:
    label_lines = wrap_words(label, w - 24, FONT_PX["label"], bold=True)
    subline_values: list[str] = []
    for subline in sublines:
        subline_values.extend(wrap_words(subline, w - 20, FONT_PX["small"]))
    line_h = 17
    total_h = len(label_lines) * line_h + (6 if subline_values else 0) + len(subline_values) * line_h
    if total_h + 22 > h:
        h = total_h + 22
    start_y = y + (h - total_h) / 2 + 12
    out = [rect(x, y, w, h, fill, stroke, radius=radius, cls="flow-box")]
    box_meta = {"data-box": f"{x},{y},{w},{h}"}
    for i, label_line in enumerate(label_lines):
        if i == 0 and label_tex is not None and len(label_lines) == 1:
            out.append(math_label(x + w / 2, start_y, label_tex, label, cls="label", anchor="middle"))
        else:
            out.append(text(x + w / 2, start_y + i * line_h, label_line, cls="label", anchor="middle", attrs=box_meta))
    sub_start = start_y + len(label_lines) * line_h + (6 if subline_values else 0)
    for i, subline in enumerate(subline_values):
        out.append(text(x + w / 2, sub_start + i * line_h, subline, cls="small", anchor="middle", attrs=box_meta))
    return out


def arrow(x1: float, y1: float, x2: float, y2: float) -> str:
    return f'<path class="arrow" d="M {x1:.1f} {y1:.1f} L {x2:.1f} {y2:.1f}"/>'


def elbow_arrow(points: list[tuple[float, float]]) -> str:
    if len(points) < 2:
        raise ValueError("elbow_arrow requires at least two points")
    d = " ".join(("M" if i == 0 else "L") + f" {x:.1f} {y:.1f}" for i, (x, y) in enumerate(points))
    return f'<path class="arrow" d="{d}"/>'


def polyline(points: list[tuple[float, float]], color: str, width: float = 2.5, dash: str | None = None) -> str:
    pts = " ".join(f"{x:.1f},{y:.1f}" for x, y in points)
    dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
    return f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="{width}" stroke-linejoin="round" stroke-linecap="round"{dash_attr}/>'


def line(x1: float, y1: float, x2: float, y2: float, color: str, width: float = 1.3, dash: str | None = None) -> str:
    dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
    return f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{color}" stroke-width="{width}"{dash_attr}/>'


def _shoelace_area(poly: list[tuple[float, float]]) -> float:
    """Unsigned area of a simple polygon via the shoelace formula."""
    if len(poly) < 3:
        return 0.0
    s = 0.0
    for i in range(len(poly)):
        x1, y1 = poly[i]
        x2, y2 = poly[(i + 1) % len(poly)]
        s += x1 * y2 - x2 * y1
    return abs(s) / 2.0


def _poly_centroid(poly: list[tuple[float, float]]) -> tuple[float, float]:
    """Area centroid of a simple polygon; vertex mean fallback if degenerate."""
    a = cx = cy = 0.0
    n = len(poly)
    for i in range(n):
        x1, y1 = poly[i]
        x2, y2 = poly[(i + 1) % n]
        cross = x1 * y2 - x2 * y1
        a += cross
        cx += (x1 + x2) * cross
        cy += (y1 + y2) * cross
    if abs(a) < 1e-9:
        return sum(p[0] for p in poly) / n, sum(p[1] for p in poly) / n
    return cx / (3 * a), cy / (3 * a)


def _clip_poly_to_rect(
    poly: list[tuple[float, float]], xmin: float, ymin: float, xmax: float, ymax: float
) -> list[tuple[float, float]]:
    """Sutherland-Hodgman clip of a polygon against an axis-aligned rectangle.

    Returns the clipped vertex ring (empty if the polygon misses the rectangle).
    Consecutive duplicate vertices are removed for a clean SVG polygon. SVG y grows
    downward; area is orientation-independent so this does not affect the weights.
    """
    def _clip_edge(pts, keep, cross):
        out: list[tuple[float, float]] = []
        for i in range(len(pts)):
            cur, prev = pts[i], pts[i - 1]
            cur_in, prev_in = keep(cur), keep(prev)
            if cur_in:
                if not prev_in:
                    out.append(cross(prev, cur))
                out.append(cur)
            elif prev_in:
                out.append(cross(prev, cur))
        return out

    def _cross_x(p, q, bound):
        (px, py), (qx, qy) = p, q
        t = (bound - px) / (qx - px)
        return (bound, py + t * (qy - py))

    def _cross_y(p, q, bound):
        (px, py), (qx, qy) = p, q
        t = (bound - py) / (qy - py)
        return (px + t * (qx - px), bound)

    pts = list(poly)
    pts = _clip_edge(pts, lambda p: p[0] >= xmin, lambda a, b: _cross_x(a, b, xmin))
    pts = _clip_edge(pts, lambda p: p[0] <= xmax, lambda a, b: _cross_x(a, b, xmax))
    pts = _clip_edge(pts, lambda p: p[1] >= ymin, lambda a, b: _cross_y(a, b, ymin))
    pts = _clip_edge(pts, lambda p: p[1] <= ymax, lambda a, b: _cross_y(a, b, ymax))
    cleaned: list[tuple[float, float]] = []
    for p in pts:
        if not cleaned or abs(p[0] - cleaned[-1][0]) > 1e-6 or abs(p[1] - cleaned[-1][1]) > 1e-6:
            cleaned.append(p)
    if (
        len(cleaned) > 1
        and abs(cleaned[0][0] - cleaned[-1][0]) < 1e-6
        and abs(cleaned[0][1] - cleaned[-1][1]) < 1e-6
    ):
        cleaned.pop()
    return cleaned


def figure_01() -> str:
    body: list[str] = []
    stages = [
        ("Climate and flood inputs", COLORS["light_blue"], COLORS["source"], ["NASA-NEX GDDP-CMIP6", "CEMS-GloFAS/JRC RP-100"]),
        ("Source preparation", "#edf7ff", COLORS["source"], ["BCSD applied by NASA", "India clip + unit conversion"]),
        ("Grid-first index compute", COLORS["light_teal"], COLORS["process"], ["Annual per-cell indices", "Static flood metrics separately"]),
        ("Spatial + temporal aggregation", "#e8f4f2", COLORS["process"], ["0.25 deg grid -> polygons", "daily -> annual ->", "period -> ensemble"]),
        ("Composite output", COLORS["light_rose"], COLORS["output"], ["0-100 higher = worse", "District and block views"]),
    ]
    x0, y, w, h, gap = 36, 150, 178, 140, 38
    stage_xs = [x0 + i * (w + gap) for i in range(6)]
    stage_defs = stages[:4] + [None] + [stages[4]]
    for i, stage in enumerate(stage_defs):
        if stage is None:
            continue
        label, fill, stroke, subs = stage
        x = stage_xs[i]
        body.extend(box(x, y, w, h, fill, stroke, label, subs))
    for i in range(3):
        body.append(arrow(stage_xs[i] + w + 2, y + h / 2, stage_xs[i + 1] - 2, y + h / 2))
    bx = stage_xs[4]
    body.append(text(bx + w / 2, y - 14, "Bundle construction", "label", "middle"))
    branch_h = 64
    body.extend(box(bx, y, w, branch_h, "#fff8e6", COLORS["hazard"], "Thematic", ["frozen national rulers"], radius=5))
    body.extend(box(bx, y + h - branch_h, w, branch_h, "#fff8e6", COLORS["hazard"], "Sectoral", ["abs/chg/impact lenses"], radius=5))
    body.append(elbow_arrow([(stage_xs[3] + w + 2, y + h / 2), (bx - 20, y + h / 2), (bx - 20, y + branch_h / 2), (bx - 2, y + branch_h / 2)]))
    body.append(elbow_arrow([(stage_xs[3] + w + 2, y + h / 2), (bx - 20, y + h / 2), (bx - 20, y + h - branch_h / 2), (bx - 2, y + h - branch_h / 2)]))
    out_x = stage_xs[5]
    body.append(arrow(bx + w + 2, y + branch_h / 2, out_x - 2, y + branch_h / 2))
    body.append(arrow(bx + w + 2, y + h - branch_h / 2, out_x - 2, y + h - branch_h / 2))
    body.extend(
        box(
            36,
            330,
            1258,
            64,
            "#f4f6f8",
            COLORS["grey"],
            "Hazard-pressure scope",
            ["Composite scores are hazard-pressure indices; exposure and vulnerability are not inputs."],
            radius=5,
        )
    )
    body.append(text(60, 492, "Section path", "label"))
    strip = [("2", "Data"), ("3", "Downscaling"), ("4", "Grid-first"), ("5", "Metrics"), ("6/7", "Bundles"), ("8", "Output")]
    sx, sy = 165, 470
    for i, (sec, lab) in enumerate(strip):
        x = sx + i * 160
        body.append(f'<circle cx="{x}" cy="{sy}" r="21" fill="#ffffff" stroke="#8b95a1" stroke-width="1.5"/>')
        body.append(text(x, sy + 5, sec, "label", "middle"))
        body.append(text(x, sy + 44, lab, "small", "middle"))
        if i < len(strip) - 1:
            body.append(arrow(x + 27, sy, x + 131, sy))
    return Svg(width=1320).wrap(body, "FIG-01. End-to-end pipeline flow", "IRT pipeline schematic.")


def figure_02() -> str:
    """Show interacting risk determinants and the hazard indicators covered here."""
    body = [
        text(600, 110, "IRT’s hazard indicators support a wider climate-risk assessment.", "label", "middle"),
    ]
    circles = [(205, 420, "#f4f6f8"), (395, 420, "#f4f6f8"), (300, 270, COLORS["light_teal"])]
    for cx, cy, fill in circles:
        body.append(f'<circle cx="{cx}" cy="{cy}" r="145" fill="{fill}" fill-opacity="0.8"/>')
    for cx, cy, _fill in circles:
        stroke = COLORS["process"] if cy == 270 else COLORS["grey"]
        body.append(f'<circle cx="{cx}" cy="{cy}" r="145" fill="none" stroke="{stroke}" stroke-width="2"/>')
    body.extend([
        text(300, 205, "Hazard", "label", "middle"),
        text(300, 238, "IRT indicators", "label", "middle"),
        rect(257, 329, 86, 38, "white", COLORS["process"], radius=6),
        text(300, 355, "Risk", "label", "middle"),
        text(175, 450, "Exposure", "label", "middle"),
        text(175, 485, "People, assets", "label", "middle", {"style": "font-weight:400"}),
        text(175, 514, "and crops", "label", "middle", {"style": "font-weight:400"}),
        text(425, 450, "Vulnerability", "label", "middle"),
        text(425, 485, "Sensitivity and", "label", "middle", {"style": "font-weight:400"}),
        text(425, 514, "capacity to cope", "label", "middle", {"style": "font-weight:400"}),
        text(640, 200, "Hazard domains covered in this note", "label"),
    ])
    domains = ["Extreme heat", "Humid heat", "Cold", "Drought", "Extreme rainfall", "Riverine flooding"]
    for index, domain in enumerate(domains):
        y = 238 + index * 31
        body.append(f'<circle cx="648" cy="{y - 6}" r="3" fill="{COLORS["process"]}"/>')
        body.append(text(666, y, domain, "label", attrs={"style": "font-weight:400"}))
    body.extend([
        text(640, 465, "Exposure and vulnerability", "label"),
        text(640, 496, "need separate assessment", "label"),
        text(640, 531, "using local evidence and relevant data.", "label", attrs={"style": "font-weight:400"}),
    ])
    return Svg().wrap(
        body,
        "Figure 1. Hazard, exposure and vulnerability",
        "Three overlapping circles show hazard, exposure and vulnerability interacting, "
        "with risk at their shared centre. The hazard circle is highlighted in teal. "
        "The six hazard domains covered here are extreme heat, humid heat, cold, drought, "
        "extreme rainfall and riverine flooding. Exposure includes people, assets and crops; "
        "vulnerability includes sensitivity and capacity to cope. These require separate assessment.",
    )


def draw_grid(x: float, y: float, cols: int, rows: int, cell: float, fill: str, stroke: str, heavy: int = 0) -> list[str]:
    out = [f'<rect x="{x}" y="{y}" width="{cols * cell}" height="{rows * cell}" fill="{fill}" stroke="{stroke}" stroke-width="1.4"/>']
    for c in range(1, cols):
        out.append(line(x + c * cell, y, x + c * cell, y + rows * cell, stroke, 0.8 if c != heavy else 2))
    for r in range(1, rows):
        out.append(line(x, y + r * cell, x + cols * cell, y + r * cell, stroke, 0.8 if r != heavy else 2))
    return out


def cdf_points(x: float, y: float, w: float, h: float, shift: float) -> list[tuple[float, float]]:
    pts: list[tuple[float, float]] = []
    for i in range(80):
        t = i / 79
        xx = x + t * w
        yy = y + h - h / (1 + 2.71828 ** (-10 * (t - shift)))
        pts.append((xx, yy))
    return pts


def figure_05() -> str:
    """Show complete-year coverage, alternative SSPs and shared reporting years."""
    body = [text(600, 110, "IRT summarises a historical baseline and three future periods.", "label", "middle")]
    x0, x1 = 260, 1140

    def xpos(year: int) -> float:
        """Locate the beginning of a year; 2101 closes the complete year 2100."""
        return x0 + (year - 1950) / 151 * (x1 - x0)

    def period_bar(start: int, end: int, y: int, fill: str, stroke: str, label: str, cells: bool = False) -> None:
        """Draw an inclusive interval, optionally exposing each complete year."""
        body.append(rect(xpos(start), y, xpos(end + 1) - xpos(start), 38, fill, stroke, radius=0))
        body[-1] = body[-1].replace('/>', f' data-start-year="{start}" data-end-year="{end}"/>')
        if cells:
            for year in range(start + 1, end + 1):
                body.append(line(xpos(year), y, xpos(year), y + 38, stroke, 0.35))
        body.append(text((xpos(start) + xpos(end + 1)) / 2, y + 25, label, "label", "middle"))

    split = xpos(2015)
    body.append(text(55, 205, "Climate data", "label"))
    period_bar(1950, 2014, 180, COLORS["light_blue"], COLORS["source"], "Historical: 1950–2014")
    body.append(line(split, 169, split, 229, COLORS["source"], 2))
    for y, scenario in [(150, "SSP2-4.5"), (210, "SSP5-8.5")]:
        period_bar(2015, 2100, y, COLORS["light_teal"], COLORS["process"], f"{scenario}: 2015–2100")

    axis_y = 285
    body.append(line(x0, axis_y, x1, axis_y, COLORS["muted"], 1.4))
    for year in [1950, 1990, 2020, 2040, 2060, 2080, 2100]:
        centre = xpos(year) + (xpos(year + 1) - xpos(year)) / 2
        body.append(line(centre, axis_y - 5, centre, axis_y + 5, COLORS["muted"]))
        body.append(text(centre, axis_y + 28, str(year), "label", "middle", {"style": "font-weight:400"}))

    rows = [(1990, 2010, 350, "Historical baseline"), (2020, 2040, 420, "Early century"),
            (2040, 2060, 480, "Mid-century"), (2060, 2080, 540, "Late century")]
    for start, end, y, label in rows:
        body.append(text(55, y + 25, label, "label"))
        fill = COLORS["light_amber"] if start == 1990 else COLORS["light_teal"]
        stroke = COLORS["hazard"] if start == 1990 else COLORS["process"]
        period_bar(start, end, y, fill, stroke, f"{start}–{end}", cells=True)
    for year, upper_y in [(2040, 420), (2060, 480)]:
        for y in [upper_y, upper_y + 60]:
            body.append(rect(xpos(year), y, xpos(year + 1) - xpos(year), 38, COLORS["process"], COLORS["process"], radius=0))
        centre = (xpos(year) + xpos(year + 1)) / 2
        body.append(line(centre, upper_y + 38, centre, upper_y + 60, COLORS["process"], 1.5, "3 3"))
        body.append(text(xpos(year + 1) + 10, upper_y + 53, f"{year} is in both periods", "label", attrs={"style": "font-weight:400"}))
    body.extend([
        text(600, 620, "Each reporting period contains 21 complete calendar years.", "label", "middle"),
        text(600, 670, "Riverine flood: Snapshot / Current · no time axis or SSP scenario", "label", "middle", {"style": "font-weight:400"}),
    ])
    return Svg().wrap(
        body,
        "Figure 2. Temporal coverage and analysis periods",
        "Historical climate data cover 1950–2014 and branch into separate SSP2-4.5 and SSP5-8.5 "
        "projections for 2015–2100. On the same year scale, the historical baseline is 1990–2010, "
        "Early century is 2020–2040, Mid-century is 2040–2060 and Late century is 2060–2080. "
        "Each reporting bar spans 21 complete years. Highlighted cells show that 2040 and 2060 "
        "are each counted in two adjacent periods. The static riverine flood input has no time axis.",
    )


def figure_06() -> str:
    """Illustrate NASA's upstream BCSD processing of the product used by IRT."""
    body = [text(600, 110, "NASA applies BCSD before releasing the climate projections used by IRT.", "label", "middle")]
    body.extend([
        text(150, 180, "Climate-model output", "label", "middle"),
        text(150, 212, "Coarse grid", "label", "middle", {"style": "font-weight:400"}),
        text(510, 180, "1. Bias correction", "label", "middle"),
        text(1000, 180, "2. Spatial disaggregation", "label", "middle"),
        text(1000, 212, "Adds reference spatial detail", "label", "middle", {"style": "font-weight:400"}),
    ])
    body.extend(draw_grid(70, 280, 2, 2, 80, COLORS["light_blue"], COLORS["source"]))
    body.append(arrow(240, 360, 290, 360))

    # Two illustrative CDFs: the arrow path preserves cumulative probability.
    left, top, width, height = 350, 270, 300, 170
    bottom = top + height
    body.extend([
        line(left, bottom, left + width, bottom, COLORS["muted"], 1.4),
        line(left, bottom, left, top, COLORS["muted"], 1.4),
        text(left - 16, bottom + 6, "0", "label", "end"),
        text(left - 16, top + 6, "1", "label", "end"),
        text(500, 244, "Cumulative probability", "label", "middle", {"style": "font-weight:400"}),
    ])
    samples = [i / 60 for i in range(61)]
    body.append(polyline([(left + width * t, bottom - height * t**2) for t in samples], COLORS["source"], 2.5))
    body.append(polyline([(left + width * t, bottom - height * math.sqrt(t)) for t in samples], COLORS["process"], 2.5))
    probability = 0.64
    model_x = left + width * math.sqrt(probability)
    corrected_x = left + width * probability**2
    prob_y = bottom - height * probability
    body.extend([
        arrow(model_x, bottom, model_x, prob_y),
        arrow(model_x, prob_y, corrected_x, prob_y),
        arrow(corrected_x, prob_y, corrected_x, bottom),
        math_label(model_x, bottom + 30, "x", "x", size=18),
        math_label(corrected_x, bottom + 30, "x'", "x′", size=18),
        text(375, 292, "Reference", "label", attrs={"style": "fill:#2b8a7e"}),
        text(625, 390, "Model", "label", "end", {"style": "fill:#2f80b7"}),
        text(500, 493, "Daily value (illustrative scale)", "label", "middle", {"style": "font-weight:400"}),
        formula_quantile_mapping(500, 530, "middle"),
        arrow(690, 360, 900, 360),
        text(795, 335, "Corrected values", "label", "middle", {"style": "font-weight:400"}),
    ])
    body.extend(draw_grid(930, 280, 8, 8, 20, COLORS["light_teal"], COLORS["process"], heavy=4))
    body.extend([
        text(1010, 260, "0.25° grid", "label", "middle"),
        text(1010, 480, "NEX-GDDP-CMIP6", "label", "middle"),
        text(1010, 511, "Published product used by IRT", "label", "middle", {"style": "font-weight:400"}),
        rect(310, 590, 490, 80, COLORS["light_blue"], COLORS["source"], radius=6),
        text(555, 621, "Global Meteorological Forcing Dataset", "label", "middle"),
        text(555, 650, "GMFD: historical reference data", "label", "middle", {"style": "font-weight:400"}),
        arrow(420, 590, 420, 555),
        '<path d="M 800 630 L 865 630 L 865 415 L 920 415" fill="none" stroke="#2f80b7" stroke-width="2" marker-end="url(#arrow)"/>',
    ])
    return Svg().wrap(
        body,
        "Figure 3. NASA's bias correction and spatial disaggregation",
        "NASA processes coarse climate-model output in two stages. The bias-correction panel "
        "shows a model value mapped up to its cumulative probability, across to the reference "
        "distribution at the same probability and down to its corrected value. GMFD historical "
        "reference data support both bias correction and the finer spatial patterns used for "
        "disaggregation. Coarse and fine grids depict the same illustrative area. The released "
        "NEX-GDDP-CMIP6 product has a 0.25-degree grid and is used directly by IRT.",
    )


def figure_08() -> str:
    """Show tiled administrative units and a geometrically consistent block zoom."""
    body = [text(600, 110, "District and block values combine the climate cells they overlap.", "label", "middle")]
    body.extend([
        text(280, 180, "Illustrative district", "label", "middle"),
        text(890, 180, "Zoom: the same blocks, enlarged 2×", "label", "middle"),
    ])
    cell_values = [62, 48, 54, 62, 48, 56]
    fills = {48: "#edf8f5", 54: "#c5e8df", 56: "#a9dcd0", 62: "#7bc6b5"}
    for index, value in enumerate(cell_values):
        x, y = 100 + (index % 3) * 120, 250 + (index // 3) * 120
        body.append(rect(x, y, 120, 120, fills[value], "none"))
    # These ten rectangles partition the district without gaps or overlaps.
    blocks = [(100, 250, 60, 60, "A1"), (100, 310, 60, 60, "A2"),
              (160, 250, 100, 120, "B"), (260, 250, 80, 120, "C"),
              (340, 250, 120, 60, "D"), (340, 310, 120, 60, "E"),
              (100, 370, 90, 120, "F"), (190, 370, 90, 120, "G"),
              (280, 370, 90, 120, "H"), (370, 370, 90, 120, "I")]
    for x, y, width, height, name in blocks:
        body.append(f'<rect x="{x}" y="{y}" width="{width}" height="{height}" fill="none" stroke="#1f2933" stroke-width="1.4" data-map="district" data-block="{name}"/>')
    for x in [220, 340]:
        body.append(line(x, 250, x, 490, COLORS["muted"], 1.5, "5 4"))
    body.append(line(100, 370, 460, 370, COLORS["muted"], 1.5, "5 4"))
    body.append(rect(100, 250, 360, 240, "none", COLORS["ink"], stroke_width=3))
    for x, y, value in [(130, 292, 62), (300, 345, 48), (400, 345, 54),
                        (145, 445, 62), (250, 445, 48), (415, 445, 56)]:
        body.append(text(x, y, str(value), "label", "middle"))
    for x, name in [(210, "B"), (300, "C")]:
        body.append(text(x, 280, name, "label", "middle"))
    # Locator corners and leaders identify the exact two-cell source footprint.
    body.extend([
        line(100, 242, 340, 242, COLORS["source"], 2),
        line(100, 242, 100, 250, COLORS["source"], 2),
        line(340, 242, 340, 250, COLORS["source"], 2),
        line(340, 242, 650, 250, COLORS["grey"], 1, "4 4"),
        line(340, 370, 650, 490, COLORS["grey"], 1, "4 4"),
    ])
    # The zoom uses exactly the same coordinates under a 2× affine transform.
    for index, value in enumerate(cell_values[:2]):
        body.append(rect(650 + index * 240, 250, 240, 240, fills[value], "none"))
    for x, y, width, height, name in blocks[:4]:
        zx, zy = 650 + (x - 100) * 2, 250 + (y - 250) * 2
        body.append(f'<rect x="{zx}" y="{zy}" width="{width * 2}" height="{height * 2}" fill="none" stroke="#1f2933" stroke-width="2" data-map="zoom" data-block="{name}"/>')
    body.extend([
        line(890, 250, 890, 490, COLORS["muted"], 1.5, "5 4"),
        text(770, 233, "Cell: 62 days/year", "label", "middle"),
        text(1010, 233, "Cell: 48 days/year", "label", "middle"),
    ])
    left_fraction = (220 - 160) / 100
    blended = left_fraction * 62 + (1 - left_fraction) * 48
    for x, y, name, value in [(710, 292, "A1", 62), (710, 412, "A2", 62),
                               (830, 345, "B", blended), (1050, 345, "C", 48)]:
        body.append(text(x, y, f"Block {name}", "label", "middle"))
        body.append(text(x, y + 32, f"{value:g}", "label", "middle"))
    district_mean = sum(cell_values) / len(cell_values)
    body.extend([
        text(280, 530, f"District = {district_mean:g} days/year", "label", "middle"),
        text(280, 561, "Mean of six equal-area cells", "label", "middle", {"style": "font-weight:400"}),
        text(650, 530, "A1 and A2 share 62; C takes 48.", "label", attrs={"style": "font-weight:400"}),
        text(650, 561, f"B: 0.60 × 62 + 0.40 × 48 = {blended:g}", "label", attrs={"style": "font-weight:400"}),
        line(100, 610, 220, 610, COLORS["ink"], 2),
        line(100, 604, 100, 616, COLORS["ink"], 2),
        line(220, 604, 220, 616, COLORS["ink"], 2),
        text(160, 643, "One 0.25° cell", "label", "middle", {"style": "font-weight:400"}),
        line(400, 611, 440, 611, COLORS["ink"], 2),
        text(450, 617, "Block boundary", "label", attrs={"style": "font-weight:400"}),
        line(400, 643, 440, 643, COLORS["muted"], 1.5, "5 4"),
        text(450, 649, "Climate grid", "label", attrs={"style": "font-weight:400"}),
        text(950, 608, "Hot days (TX ≥ 30°C), days/year", "label", "middle"),
    ])
    for index, value in enumerate([48, 54, 56, 62]):
        x = 810 + index * 70
        body.append(rect(x, 624, 70, 20, fills[value], "none"))
        body.append(text(x + 35, 672, str(value), "label", "middle", {"style": "font-weight:400"}))
    return Svg().wrap(
        body,
        "Figure 4. Climate-grid values at district and block levels",
        "An illustrative district is fully partitioned into ten blocks and covers six climate cells. "
        "The cell counts are 62, 48, 54, 62, 48 and 56 hot days, averaging 55. A linked two-times "
        "zoom preserves the block and grid geometry. Blocks A1 and A2 lie within the 62-day cell; "
        "C lies within the 48-day cell. Block B covers 60 percent of its area in the 62-day cell "
        "and 40 percent in the 48-day cell, giving 56.4 days. Colour shows cell counts; solid "
        "lines show blocks and dashed lines show the climate grid.",
    )


def figure_09() -> str:
    """Pair temperature curves and numbered tiles with two calculation paths."""
    city = [36, 37, 38, 37, 36]
    valley = [28, 29, 30, 29, 28]
    average = [(a + b) / 2 for a, b in zip(city, valley)]
    threshold = 35
    body = [
        text(600, 85, "The order of calculation changes the result.", "label", "middle"),
        text(600, 125, "Five days · two equal-area cells · threshold 35°C", "label", "middle", {"style": "font-weight:400"}),
        text(100, 175, "Daily maximum temperature (°C)", "label"),
        text(925, 175, "The same values, day by day (°C)", "label", "middle"),
    ]

    def ypos(value: float) -> float:
        """Position a temperature on the shared 27–39°C axis."""
        return 400 - (value - 27) / 12 * 200

    for value in [28, 30, 32, 34, 36, 38]:
        y = ypos(value)
        body.append(line(100, y, 640, y, COLORS["grid"], 0.9))
        body.append(text(84, y + 6, str(value), "label", "end", {"style": "font-weight:400"}))
    body.extend([
        line(100, 200, 100, 400, COLORS["muted"], 1.4),
        line(100, 400, 640, 400, COLORS["muted"], 1.4),
        line(100, ypos(threshold), 640, ypos(threshold), COLORS["hazard"], 2, "6 5"),
        text(115, ypos(threshold) + 24, "35°C threshold", "label", attrs={"style": "font-weight:400"}),
    ])
    series = [("City cell", city, COLORS["output"], None, 135),
              ("Valley cell", valley, COLORS["source"], None, 340),
              ("District average", average, COLORS["muted"], "7 5", 545)]
    for name, values, color, dash, legend_x in series:
        points = [(130 + index * 115, ypos(value)) for index, value in enumerate(values)]
        body.append(polyline(points, color, 2.8, dash))
        for (x, y), value in zip(points, values):
            fill = color if value >= threshold else "white"
            body.append(f'<circle cx="{x}" cy="{y}" r="5" fill="{fill}" stroke="{color}" stroke-width="2" data-series="{name}" data-temperature="{value}"/>')
        body.append(line(legend_x - 35, 460, legend_x - 10, 460, color, 2.8, dash))
        body.append(text(legend_x, 466, name, "label", attrs={"style": "font-weight:400"}))
    for index in range(5):
        body.append(text(130 + index * 115, 430, f"Day {index + 1}", "label", "middle", {"style": "font-weight:400"}))
        body.append(text(842 + index * 65, 230, f"Day {index + 1}", "label", "middle", {"style": "font-weight:400"}))
    for name, values, y in [("City cell", city, 250), ("Valley cell", valley, 320)]:
        body.append(text(690, y + 29, name, "label", attrs={"style": "font-weight:400"}))
        for index, value in enumerate(values):
            fill = COLORS["light_rose"] if value >= threshold else "white"
            stroke = COLORS["output"] if value >= threshold else COLORS["grey"]
            x = 815 + index * 65
            body.append(rect(x, y, 54, 44, fill, stroke, radius=4))
            body.append(text(x + 27, y + 29, str(value), "label", "middle"))
    body.append(text(925, 402, "Highlighted tiles and filled markers: ≥ 35°C", "label", "middle", {"style": "font-weight:400"}))
    city_count = sum(value >= threshold for value in city)
    valley_count = sum(value >= threshold for value in valley)
    grid_first = (city_count + valley_count) / 2
    admin_first = sum(value >= threshold for value in average)
    body.extend([
        line(80, 492, 1140, 492, COLORS["grid"], 1),
        line(600, 510, 600, 665, COLORS["grid"], 1),
        text(300, 530, "Count first (IRT)", "label", "middle", {"style": "fill:#2b8a7e"}),
        text(300, 566, f"City: {city_count} days; valley: {valley_count} days", "label", "middle", {"style": "font-weight:400"}),
        arrow(300, 578, 300, 601),
        text(300, 630, "Average the two cell counts", "label", "middle", {"style": "font-weight:400"}),
        text(300, 667, f"({city_count} + {valley_count}) ÷ 2 = {grid_first:g} hot days", "label", "middle"),
        text(900, 530, "Average temperatures first", "label", "middle"),
        text(900, 566, "32, 33, 34, 33, 32°C", "label", "middle", {"style": "font-weight:400"}),
        arrow(900, 578, 900, 601),
        text(900, 630, "Count days at or above 35°C", "label", "middle", {"style": "font-weight:400"}),
        text(900, 667, f"{admin_first} hot days", "label", "middle"),
    ])
    return Svg().wrap(
        body,
        "Figure 5. Counting hot days before spatial averaging",
        "A line chart and numbered tiles show the same five daily temperatures for two equal-area "
        "cells: city 36, 37, 38, 37, 36°C and valley 28, 29, 30, 29, 28°C. Their daily district "
        "average is 32, 33, 34, 33, 32°C. Filled markers and highlighted tiles identify temperatures "
        "at or above 35°C. Two parallel calculation paths below show the effect of operation order. "
        "Counting first gives five city days and zero valley days, averaging 2.5. Averaging "
        "temperatures first gives zero qualifying days. The 2.5 is a spatial mean over the "
        "five-day example, not an event lasting 2.5 days.",
    )


def figure_10() -> str:
    """Explain physical overlap weights with exact, reproducible schematic areas."""
    gx, gy, cell = 90, 230, 190
    full_area = 600
    values = [30, 50, 70, 60]
    shades = {30: "#edf8f5", 50: "#d3eee6", 60: "#aadbcf", 70: "#82c8b8"}
    # Quarter-cell coordinates make every displayed overlap area exact.
    vertices = [(0.5, 0), (2, 0), (2, 1.5), (1, 1.5),
                (1, 2), (0.75, 2), (0.75, 1), (0.5, 1)]
    block = [(gx + x * cell, gy + y * cell) for x, y in vertices]
    body = [
        text(600, 95, "Each cell contributes according to the area it shares with the block.", "label", "middle"),
        text(280, 180, "Four climate cells", "label", "middle"),
        text(280, 210, "Each cell: 600 km² (illustrative)", "label", "middle", {"style": "font-weight:400"}),
        text(885, 180, "Area-weighted average", "label", "middle"),
        formula_area_weighted_average(885, 220),
    ]
    rows: list[tuple[str, int, float, float]] = []
    for index, value in enumerate(values):
        name = chr(65 + index)
        x, y = gx + (index % 2) * cell, gy + (index // 2) * cell
        body.append(f'<rect x="{x}" y="{y}" width="{cell}" height="{cell}" fill="{shades[value]}" stroke="#8b95a1" stroke-width="1.2" data-cell="{name}" data-area-km2="{full_area}"/>')
        body.append(text(x + 28, y + 33, name, "label"))
        body.append(text(x + 28, y + 63, str(value), "label"))
        piece = _clip_poly_to_rect(block, x, y, x + cell, y + cell)
        area = _shoelace_area(piece) / (cell * cell) * full_area
        rows.append((name, value, area, value * area))
    points = " ".join(f"{x:g},{y:g}" for x, y in block)
    body.append(f'<polygon points="{points}" fill="none" stroke="#1f2933" stroke-width="3" data-boundary="block"/>')
    for x, y, label in [(232.5, 355, "300 km²"), (375, 355, "600 km²"), (400, 477, "300 km²")]:
        body.append(text(x, y, label, "label", "middle", {"style": "font-weight:400"}))
    body.extend([
        text(200, 561, "150 km²", "label", "end", {"style": "font-weight:400"}),
        line(210, 555, 256, 555, COLORS["ink"], 1),
        text(280, 650, "Block average: 50 days/year", "label", "middle"),
    ])
    # Plain-language headings and the same notation as section 4.2.
    tx, ty = 620, 270
    widths = [65, 115, 150, 220]
    headers = [("Cell", "j", "j", ""), ("Hot days", "v_j", "vⱼ", "days/year"),
               ("Overlap area", "a_{ij}", "aᵢⱼ", "km²"),
               ("Value × area", "a_{ij}v_j", "aᵢⱼvⱼ", "days/year × km²")]
    x = tx
    for width, (heading, tex, fallback, units) in zip(widths, headers):
        body.append(rect(x, ty, width, 90, "#f4f6f8", COLORS["grid"], stroke_width=1))
        body.append(text(x + width / 2, ty + 25, heading, "label", "middle"))
        body.append(math_label(x + width / 2, ty + 49, tex, fallback, size=18))
        if units:
            body.append(text(x + width / 2, ty + 77, units, "label", "middle", {"style": "font-weight:400"}))
        x += width
    total_area = sum(row[2] for row in rows)
    total_contribution = sum(row[3] for row in rows)
    for index, (name, value, area, contribution) in enumerate(rows):
        body.append(f'<g data-row="{name}" data-value="{value}" data-overlap-km2="{area:g}" data-contribution="{contribution:g}">')
        x, y = tx, ty + 90 + index * 40
        for width, label in zip(widths, [name, str(value), f"{area:,.0f}", f"{contribution:,.0f}"]):
            body.append(rect(x, y, width, 40, "white", COLORS["grid"], stroke_width=0.8))
            body.append(text(x + width / 2, y + 26, label, "label", "middle", {"style": "font-weight:400"}))
            x += width
        body.append('</g>')
    x, y = tx, ty + 250
    for width, label in zip(widths, ["Total", "", f"{total_area:,.0f}", f"{total_contribution:,.0f}"]):
        body.append(rect(x, y, width, 40, COLORS["light_teal"], COLORS["grid"], stroke_width=0.8))
        body.append(text(x + width / 2, y + 26, label, "label", "middle"))
        x += width
    result = total_contribution / total_area
    body.extend([
        text(895, 602, "Divide by the total overlap area", "label", "middle"),
        math_label(895, 642, rf"\frac{{{total_contribution:,.0f}}}{{{total_area:,.0f}}}={result:g}\ \mathrm{{days/year}}", f"{total_contribution:,.0f} ÷ {total_area:,.0f} = {result:g} days/year", size=20),
        line(95, 687, 135, 687, COLORS["ink"], 3),
        text(150, 693, "Block boundary", "label", attrs={"style": "font-weight:400"}),
        text(280, 725, "Cell colour: hot days/year", "label", "middle", {"style": "font-weight:400"}),
        text(895, 695, "Areas shown in km² for readability.", "label", "middle", {"style": "font-weight:400"}),
        text(895, 727, "IRT measures overlap areas in m².", "label", "middle", {"style": "font-weight:400"}),
    ])
    for index, value in enumerate([30, 50, 60, 70]):
        x = 140 + index * 70
        body.append(rect(x, 740, 70, 12, shades[value], "none"))
        body.append(text(x + 35, 775, str(value), "label", "middle", {"style": "font-weight:400"}))
    return Svg(height=810).wrap(
        body,
        "Figure 6. Weighting cell values by physical overlap area",
        "Four equal-area schematic cells, each 600 square kilometres, have annual hot-day counts "
        "A 30, B 50, C 70 and D 60. The outlined block overlaps 300, 600, 150 and 300 square "
        "kilometres respectively. The table multiplies each count by its overlap area, giving "
        "9000, 30000, 10500 and 18000. The total 67500 divided by 1350 square kilometres gives "
        "50 days per year. Only cell values determine the colour; the outline defines coverage. "
        "IRT measures physical overlaps in square metres; square kilometres simplify this example.",
    )


def figure_11() -> str:
    """Show reduction order, the SPI maximum example and numerical model spread."""
    body = [
        text(600, 85, "Calculation order depends on the indicator.", "label", "middle"),
        text(55, 135, "1. Calculate annual indicators at each grid cell", "label"),
        text(735, 135, "Repeat for each climate model", "label", attrs={"style": "font-weight:400"}),
        text(55, 180, "2. Summarise the analysis period", "label"),
        rect(770, 165, 18, 18, COLORS["light_teal"], COLORS["process"]),
        text(800, 181, "Grid cell", "label", attrs={"style": "font-weight:400"}),
        rect(935, 165, 18, 18, COLORS["light_blue"], COLORS["source"]),
        text(965, 181, "District/block", "label", attrs={"style": "font-weight:400"}),
    ]

    def reduction(lane: str, step: int, y: int, space: str, operation: str, heading: str, detail: str) -> None:
        """Draw an operation and identify where its output values reside."""
        x, width = (320, 355) if step == 1 else (745, 395)
        fill, stroke = (COLORS["light_teal"], COLORS["process"]) if space == "cell" else (COLORS["light_blue"], COLORS["source"])
        body.append(f'<rect x="{x}" y="{y}" width="{width}" height="60" rx="5" fill="{fill}" stroke="{stroke}" stroke-width="1.4" class="flow-box" data-lane="{lane}" data-step="{step}" data-space="{space}" data-operation="{operation}"/>')
        body.append(text(x + width / 2, y + 24, heading, "label", "middle"))
        body.append(text(x + width / 2, y + 48, detail, "label", "middle", {"style": "font-weight:400"}))

    lanes = [
        ("heat-cold-rain", 210, ["Heat, cold and", "extreme rainfall"],
         ("admin", "area-mean", "Area-weight annual values", "Annual district/block values"),
         ("admin", "period-mean", "Average across years", "District/block period mean")),
        ("drought-aridity", 290, ["Drought counts", "and aridity"],
         ("cell", "period-mean", "Average across years", "Period mean at each cell"),
         ("admin", "area-mean", "Area-weight cell means", "District/block period mean")),
        ("spi-max", 370, ["SPI maximum", "drought spell"],
         ("cell", "period-maximum", "Take the maximum across years", "Largest annual spell at each cell"),
         ("admin", "area-mean", "Area-weight cell maxima", "District/block period value")),
    ]
    for lane, y, labels, first, second in lanes:
        for index, label in enumerate(labels):
            body.append(text(55, y + 24 + index * 24, label, "label"))
        reduction(lane, 1, y, *first)
        body.append(arrow(685, y + 30, 735, y + 30))
        reduction(lane, 2, y, *second)
    body.append(text(600, 466, "Each path yields one period value per model and district or block.", "label", "middle", {"style": "font-weight:400"}))

    # The text's crossed two-year SPI example, with exact operation-order results.
    body.append(text(300, 510, "SPI example: longest spells (months)", "label", "middle"))
    widths = [100, 95, 95, 150]
    table = [("", "Cell A", "Cell B", "Area mean"),
             ("Year 1", "2", "8", "5"), ("Year 2", "8", "2", "5"),
             ("Maximum", "8", "8", "5")]
    for row_index, entries in enumerate(table):
        x, y = 55, 535 + row_index * 35
        for col_index, (width, label) in enumerate(zip(widths, entries)):
            fill = "#f4f6f8" if row_index == 0 else "white"
            if row_index == 3:
                fill = COLORS["light_teal"] if col_index in [1, 2] else COLORS["light_blue"] if col_index == 3 else "#f4f6f8"
            body.append(rect(x, y, width, 35, fill, COLORS["grid"], stroke_width=0.8))
            body.append(text(x + width / 2, y + 24, label, "label", "middle", {"style": "font-weight:400"}))
            x += width
    body.extend([
        text(300, 713, "IRT: (8 + 8) ÷ 2 = 8 months", "label", "middle", {"style": "fill:#2b8a7e"}),
        text(300, 751, "Average first: max(5, 5) = 5 months", "label", "middle", {"style": "font-weight:400"}),
        text(300, 784, "Two equal-area cells; two illustrative years", "label", "middle", {"style": "font-weight:400"}),
        text(650, 510, "3. Combine model period values", "label"),
    ])
    member_values = [20, 30, 35, 40, 45, 50, 60, 80]

    def xpos(value: float) -> float:
        """Position a value on the common 10–90 days/year axis."""
        return 840 + (value - 10) / 80 * 300

    mean = sum(member_values) / len(member_values)
    middle = len(member_values) // 2
    median = (member_values[middle - 1] + member_values[middle]) / 2
    body.append('<g data-ensemble="illustrative" data-n="8">')
    for value in [20, 40, 60, 80]:
        body.append(line(xpos(value), 535, xpos(value), 720, COLORS["grid"], 0.8))
        body.append(line(xpos(value), 720, xpos(value), 727, COLORS["muted"], 1))
        body.append(text(xpos(value), 750, str(value), "label", "middle", {"style": "font-weight:400"}))
    for label, y in [("8 valid models", 556), ("Mean", 626), ("Median", 686)]:
        body.append(text(650, y, label, "label", attrs={"style": "font-weight:400"}))
    for value in member_values:
        body.append(f'<circle cx="{xpos(value)}" cy="550" r="4" fill="#52606d" data-model-value="{value}"/>')
    body.extend([
        f'<line x1="{xpos(mean)}" x2="{xpos(mean)}" y1="610" y2="630" stroke="#2b8a7e" stroke-width="4" data-stat="mean" data-value="{mean:g}"/>',
        text(1150, 626, f"{mean:g}", "label", attrs={"style": "font-weight:400"}),
        f'<line x1="{xpos(median)}" x2="{xpos(median)}" y1="670" y2="690" stroke="#1f2933" stroke-width="3" data-stat="median" data-value="{median:g}"/>',
        text(1150, 686, f"{median:g}", "label", attrs={"style": "font-weight:400"}),
        line(840, 720, 1140, 720, COLORS["muted"], 1.4),
        text(1000, 784, "Illustrative hot days/year", "label", "middle", {"style": "font-weight:400"}),
        '</g>',
    ])
    return Svg(height=830).wrap(
        body,
        "Figure 7. Period aggregation and model ensemble summaries",
        "Stage 1 calculates annual grid-cell indicators for each model. Stage 2 shows three "
        "ordered paths: heat, cold and rainfall use area weighting then period averaging; "
        "drought counts and aridity use cell period means then area weighting; SPI maximum "
        "spells use cell period maxima then area weighting. In two equal-area cells, spells "
        "of 2 and 8 months in year 1 and 8 and 2 in year 2 give an average cell maximum of "
        "8 months, compared with 5 months if averaged first. Stage 3 uses eight illustrative "
        "valid model values 20, 30, 35, 40, 45, 50, 60 and 80 hot days/year. Their mean is "
        "45 and their median is 42.5. These are the two ensemble summaries offered by the "
        "webapp where supported. The dots illustrate individual model values used in the "
        "calculation. Missing model values are excluded.",
    )


def figure_12() -> str:
    """Show actual pooled samples and a complete model year from one stored cell."""
    data_path = Path(__file__).with_name("fig_12_example_data.json")
    data = json.loads(data_path.read_text(encoding="utf-8"))
    samples = data["baseline_samples"]
    thresholds = data["threshold_c"]
    evaluation = data["evaluation_c"]
    pooled = sorted(value for sample in samples for value in sample["values_c"])
    if len(pooled) != 105 or len(samples) != 5 or len(thresholds) != 365 or len(evaluation) != 365:
        raise ValueError("Figure 8 requires 105 baseline samples and 365 complete daily values.")
    if not all(math.isfinite(value) for value in pooled + thresholds + evaluation):
        raise ValueError("Figure 8 example contains missing or non-finite temperatures.")
    position = (len(pooled) - 1) * 0.9
    lower, upper = math.floor(position), math.ceil(position)
    percentile = pooled[lower] + (position - lower) * (pooled[upper] - pooled[lower])
    if abs(percentile - thresholds[120]) > 0.0001:
        raise ValueError("Figure 8 baseline sample percentile does not match the cached 1 May threshold.")
    baseline_above = sum(value > percentile for value in pooled)
    qualifying = [(day, value) for day, (value, limit) in enumerate(zip(evaluation, thresholds), start=1) if value > limit]
    tx90p = len(qualifying) / len(evaluation) * 100
    body = [
        text(600, 85, "Each calendar day gets its own threshold from the historical baseline.", "label", "middle"),
        text(600, 130, "NEX-GDDP-CMIP6 · ACCESS-CM2 · 21.125°N, 78.125°E", "label", "middle", {"style": "font-weight:400"}),
        text(250, 180, "1. Pool baseline temperatures", "label", "middle"),
        text(250, 212, "29 Apr–3 May, 1990–2010", "label", "middle", {"style": "font-weight:400"}),
        text(870, 180, "2. Apply the daily thresholds", "label", "middle"),
        text(870, 212, "2041 · SSP2-4.5", "label", "middle", {"style": "font-weight:400"}),
        text(85, 252, "Daily maximum temperature (°C)", "label", attrs={"style": "font-weight:400"}),
        text(600, 252, "Daily maximum temperature (°C)", "label", attrs={"style": "font-weight:400"}),
        rect(215, 280, 50, 270, "#edf8f5", "none"),
    ]

    def sample_y(value: float) -> float:
        """Locate a baseline temperature on the 34–48°C axis."""
        return 550 - (value - 34) / 14 * 270

    def annual_xy(day: int, value: float) -> tuple[float, float]:
        """Locate a no-leap calendar day and temperature on the annual plot."""
        return 600 + (day - 1) / 364 * 540, 550 - (value - 24) / 28 * 270

    for value in [36, 38, 40, 42, 44, 46]:
        y = sample_y(value)
        body.append(line(85, y, 395, y, COLORS["grid"], 0.8))
        body.append(text(72, y + 6, str(value), "label", "end", {"style": "font-weight:400"}))
    body.extend([line(85, 280, 85, 550, COLORS["muted"]), line(85, 550, 395, 550, COLORS["muted"])])
    for column, (sample, date_label) in enumerate(zip(samples, ["29 Apr", "30 Apr", "1 May", "2 May", "3 May"])):
        centre = 110 + column * 65
        body.append(text(centre, 582, date_label, "label", "middle", {"style": "font-weight:400"}))
        for index, value in enumerate(sample["values_c"]):
            x = centre + (((index * 13) % 21) - 10) * 1.4
            color = COLORS["output"] if value > percentile else COLORS["source"]
            body.append(f'<circle cx="{x}" cy="{sample_y(value)}" r="3.2" fill="{color}" data-baseline-date="{sample["date"]}" data-year="{1990 + index}" data-temperature="{value}"/>')
    body.append(f'<line x1="85" x2="425" y1="{sample_y(percentile)}" y2="{sample_y(percentile)}" stroke="#2b8a7e" stroke-width="2" stroke-dasharray="6 4" data-stat="baseline-p90" data-value="{percentile}"/>')
    body.extend([
        text(435, sample_y(percentile) - 6, f"{percentile:.1f}°C", "label"),
        text(435, sample_y(percentile) + 22, "1 May p90", "label", attrs={"style": "font-weight:400"}),
        line(110, 610, 370, 610, COLORS["muted"], 1.5),
        line(110, 600, 110, 610, COLORS["muted"], 1.5),
        line(370, 600, 370, 610, COLORS["muted"], 1.5),
        text(240, 641, "±2 days around 1 May", "label", "middle", {"style": "font-weight:400"}),
        text(240, 679, "5 dates × 21 years = 105 values", "label", "middle"),
        text(240, 715, f"{baseline_above} of 105 above p90 (≈10%)", "label", "middle", {"style": "font-weight:400"}),
    ])
    for value in [24, 30, 36, 42, 48, 52]:
        y = annual_xy(1, value)[1]
        body.append(line(600, y, 1140, y, COLORS["grid"], 0.8))
        body.append(text(587, y + 6, str(value), "label", "end", {"style": "font-weight:400"}))
    for day, label in [(1, "Jan"), (60, "Mar"), (121, "May"), (182, "Jul"), (244, "Sep"), (305, "Nov")]:
        x, _y = annual_xy(day, 24)
        body.append(line(x, 280, x, 550, COLORS["grid"], 0.8))
        body.append(text(x, 582, label, "label", "middle", {"style": "font-weight:400"}))
    body.extend([line(600, 280, 600, 550, COLORS["muted"]), line(600, 550, 1140, 550, COLORS["muted"])])
    body.extend(['<g data-series="evaluation">', polyline([annual_xy(day, value) for day, value in enumerate(evaluation, start=1)], "#8b95a1", 1.1), '</g>'])
    body.extend(['<g data-series="baseline-threshold">', polyline([annual_xy(day, value) for day, value in enumerate(thresholds, start=1)], COLORS["process"], 2.6), '</g>'])
    for day, value in qualifying:
        x, y = annual_xy(day, value)
        body.append(f'<circle cx="{x}" cy="{y}" r="2.4" fill="{COLORS["output"]}" data-exceedance-day="{day}"/>')
    may_x, may_y = annual_xy(121, percentile)
    body.extend([
        elbow_arrow([(535, sample_y(percentile)), (550, sample_y(percentile)), (550, 265), (may_x, 265), (may_x, may_y - 8)]),
        f'<circle cx="{may_x}" cy="{may_y}" r="6" fill="white" stroke="#2b8a7e" stroke-width="2" data-selected-day="121"/>',
        line(600, 615, 625, 615, COLORS["process"], 2.6),
        text(635, 621, "Baseline p90", "label", attrs={"style": "font-weight:400"}),
        line(850, 615, 875, 615, "#8b95a1", 1.1),
        text(885, 621, "2041 temperatures", "label", attrs={"style": "font-weight:400"}),
        '<circle cx="605" cy="650" r="3" fill="#b8324f"/>',
        text(620, 656, f"{len(qualifying)} days above their daily thresholds", "label", attrs={"style": "font-weight:400"}),
        text(870, 715, f"TX90p = {len(qualifying)} ÷ 365 × 100 = {tx90p:.1f}%", "label", "middle"),
        text(600, 766, "The baseline thresholds stay fixed when evaluating other years.", "label", "middle", {"style": "font-weight:400"}),
    ])
    return Svg(height=810).wrap(
        body,
        "Figure 8. Baseline percentile thresholds and evaluation-year exceedances",
        f"Single-cell model example: ACCESS-CM2, NEX-GDDP-CMIP6, at 21.125°N and 78.125°E. "
        f"All 105 daily maximum temperatures from 29 April–3 May in 1990–2010 are shown. "
        f"Their linearly interpolated 90th percentile is {percentile:.1f}°C, with {baseline_above} samples above it. "
        f"The same 1 May threshold is marked on the full annual threshold curve. All 365 daily "
        f"temperatures in model year 2041 under SSP2-4.5 are plotted; {len(qualifying)} exceed their daily "
        f"thresholds, giving TX90p of {tx90p:.1f} percent. Curves and samples are from the stored "
        f"single-cell example; the threshold curve is unchanged during evaluation.",
    )


def gamma_pdf(x: float, alpha: float = 2.4, beta: float = 38.0) -> float:
    import math

    return (x ** (alpha - 1) * math.exp(-x / beta)) / (math.gamma(alpha) * beta**alpha)


def gamma_cdf_approx(x: float, alpha: float = 2.4, beta: float = 38.0) -> float:
    # Numerical integration is sufficient for this deterministic illustrative SVG.
    if x <= 0:
        return 0.0
    steps = 140
    dx = x / steps
    return min(sum(gamma_pdf((i + 0.5) * dx, alpha, beta) * dx for i in range(steps)), 0.999)


def figure_14() -> str:
    """Link a rolling rainfall total to SPI through a shared probability axis."""
    months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    monthly = [15, 10, 15, 20, 30, 80, 130, 160, 100, 45, 20, 10]
    accumulation = sum(monthly[4:7])
    shape, scale = 6, 80

    def rainfall_cdf(value: float) -> float:
        """Evaluate the exact integer-shape Gamma CDF for this illustration."""
        scaled = value / scale
        tail = math.exp(-scaled) * math.fsum(scaled**power / math.factorial(power) for power in range(shape))
        return max(0.0, min(1.0, 1 - tail))

    probability = rainfall_cdf(accumulation)
    spi = NormalDist().inv_cdf(probability)
    body = [
        text(600, 85, "SPI expresses how unusual rainfall is for the season.", "label", "middle"),
        text(55, 140, "1. Accumulate rainfall", "label"),
        text(855, 140, "Illustrative monthly totals (mm)", "label", "middle", {"style": "font-weight:400"}),
    ]
    for index, (month, value) in enumerate(zip(months, monthly)):
        x = 150 + index * 80
        selected = 4 <= index <= 6
        body.append(text(x + 35, 181, month, "label", "middle", {"style": "font-weight:400"}))
        fill = COLORS["light_blue"] if selected else "#f4f6f8"
        stroke = COLORS["source"] if selected else COLORS["grid"]
        body.append(rect(x, 200, 70, 40, fill, stroke, radius=4))
        body.append(text(x + 35, 226, str(value), "label", "middle", {"data-month": month, "data-rainfall-mm": str(value)}))
    first_left, first_right = 150 + 4 * 80, 150 + 6 * 80 + 70
    next_left, next_right = 150 + 5 * 80, 150 + 7 * 80 + 70
    body.extend([
        line(first_left, 257, first_right, 257, COLORS["source"], 2),
        line(first_left, 247, first_left, 257, COLORS["source"], 2),
        line(first_right, 247, first_right, 257, COLORS["source"], 2),
        text((first_left + first_right) / 2, 286, f"May–July: 30 + 80 + 130 = {accumulation} mm", "label", "middle"),
        line(next_left, 309, next_right, 309, COLORS["grey"], 1.5, "5 4"),
        line(next_left, 299, next_left, 309, COLORS["grey"], 1.5, "5 4"),
        line(next_right, 299, next_right, 309, COLORS["grey"], 1.5, "5 4"),
        text((next_left + next_right) / 2, 338, "Next window: June–August", "label", "middle", {"style": "font-weight:400"}),
        text(320, 380, "2. Find historical probability", "label", "middle"),
        text(945, 380, "3. Convert to SPI", "label", "middle"),
        text(320, 411, "Illustrative July reference fit", "label", "middle", {"style": "font-weight:400"}),
        formula_spi_transform(945, 411, "middle"),
    ])

    def probability_y(value: float) -> float:
        """Use the same probability scale on both distribution plots."""
        return 650 - value * 210

    def rainfall_x(value: float) -> float:
        """Place three-month rainfall on the 0–960 mm axis."""
        return 120 + value / 960 * 390

    def spi_x(value: float) -> float:
        """Place standard-normal quantiles on the −3 to +3 SPI axis."""
        return 750 + (value + 3) / 6 * 390

    body.extend([
        rect(spi_x(-3), 440, spi_x(-1) - spi_x(-3), 210, "#fdecef", "none"),
        text(815, 471, "Drought", "label", "middle"),
        text(815, 500, "SPI < −1", "label", "middle", {"style": "font-weight:400"}),
        text(60, 545, "Cumulative probability", "label", "middle", {"style": "font-weight:400", "transform": "rotate(-90 60 545)"}),
    ])
    for value in [0, 0.5, 1]:
        y = probability_y(value)
        for left, right in [(120, 510), (750, 1140)]:
            body.append(line(left, y, right, y, COLORS["grid"], 0.8))
            body.append(text(left - 15, y + 6, f"{value:g}", "label", "end", {"style": "font-weight:400"}))
    for left, right in [(120, 510), (750, 1140)]:
        body.append(line(left, 440, left, 650, COLORS["muted"], 1.4))
        body.append(line(left, 650, right, 650, COLORS["muted"], 1.4))
    for value in [0, 240, 480, 720, 960]:
        body.append(text(rainfall_x(value), 680, str(value), "label", "middle", {"style": "font-weight:400"}))
    for value in [-3, -2, -1, 0, 1, 2, 3]:
        body.append(text(spi_x(value), 680, str(value).replace("-", "−"), "label", "middle", {"style": "font-weight:400"}))
    body.extend([
        polyline([(rainfall_x(value), probability_y(rainfall_cdf(value))) for value in range(0, 961, 4)], COLORS["source"], 2.6),
        polyline([(spi_x(-3 + index / 50), probability_y(NormalDist().cdf(-3 + index / 50))) for index in range(301)], COLORS["process"], 2.6),
        line(spi_x(-1), 440, spi_x(-1), 650, COLORS["output"], 1.5, "5 4"),
    ])
    selected_y = probability_y(probability)
    body.extend([
        line(rainfall_x(accumulation), selected_y, spi_x(spi), selected_y, COLORS["hazard"], 1.8, "6 4"),
        line(rainfall_x(accumulation), selected_y, rainfall_x(accumulation), 650, COLORS["hazard"], 1.5),
        line(spi_x(spi), selected_y, spi_x(spi), 650, COLORS["hazard"], 1.5),
        f'<circle cx="{rainfall_x(accumulation)}" cy="{selected_y}" r="5" fill="#c77700" data-selected="rainfall" data-value="{accumulation}" data-probability="{probability}"/>',
        f'<circle cx="{spi_x(spi)}" cy="{selected_y}" r="5" fill="#c77700" data-selected="spi" data-value="{spi}" data-probability="{probability}"/>',
        text(630, 590, "Same probability", "label", "middle", {"style": "font-weight:400"}),
        math_label(630, 620, rf"H({accumulation})={probability:.3f}", f"H({accumulation}) = {probability:.3f}", size=18),
        text(320, 715, "Three-month rainfall (mm)", "label", "middle", {"style": "font-weight:400"}),
        text(1060, 715, "SPI", "label", "middle", {"style": "font-weight:400"}),
        math_label(spi_x(spi), 711, f"{spi:.2f}", f"{spi:.2f}".replace("-", "−"), size=18),
        math_label(320, 752, r"\alpha=6,\quad\beta=80\,\mathrm{mm},\quad q=0", "Shape 6; scale 80 mm; q = 0", size=18),
        text(320, 786, f"Illustrative historical mean: {shape * scale} mm", "label", "middle", {"style": "font-weight:400"}),
        math_label(945, 766, rf"\mathrm{{SPI}}\approx{spi:.2f}", f"SPI ≈ {spi:.2f}".replace("-", "−"), size=22),
    ])
    return Svg(height=830).wrap(
        body,
        "Figure 9. From rolling rainfall totals to SPI",
        f"Illustrative July SPI-3. May, June and July rainfall of 30, 80 and 130 mm sums to "
        f"{accumulation} mm. Brackets show May–July and the next rolling window, June–August. "
        f"The illustrative historical July reference has Gamma shape 6, scale 80 mm and "
        f"q = 0, giving mean 480 mm. Its cumulative probability at 240 mm "
        f"is {probability:.3f}. A horizontal guide carries that same probability to the standard-normal "
        f"CDF, where SPI is {spi:.2f}. The region SPI below minus one is marked as drought. "
        f"Each calendar month and accumulation timescale has its own reference fit in IRT.",
    )


def figure_15() -> str:
    """Present the unchanged IRT matrix with readable bounds and aggregation examples."""
    matrix = [[1, 2, 2, 3, 4], [2, 2, 3, 4, 4], [2, 3, 4, 4, 5],
              [3, 4, 4, 5, 5], [4, 5, 5, 5, 5]]
    depth_labels = ["0 ≤ d ≤ 0.2", "0.2 < d ≤ 0.5", "0.5 < d ≤ 1.0", "1.0 < d ≤ 2.5", "d > 2.5"]
    extent_labels = ["0% ≤ e ≤ 1%", "1% < e ≤ 5%", "5% < e ≤ 15%", "15% < e ≤ 25%", "25% < e ≤ 100%"]
    colors = {1: "#fff7ec", 2: "#fdd49e", 3: "#fc8d59", 4: "#d7301f", 5: "#7f0000"}
    names = {1: "Very low", 2: "Low", 3: "Moderate", 4: "High", 5: "Extreme"}

    def luminance(color: str) -> float:
        """Return WCAG relative luminance for a six-digit sRGB colour."""
        rgb = [int(color[index:index + 2], 16) / 255 for index in (1, 3, 5)]
        linear = [value / 12.92 if value <= 0.04045 else ((value + 0.055) / 1.055)**2.4 for value in rgb]
        return sum(value * weight for value, weight in zip(linear, [0.2126, 0.7152, 0.0722]))

    body = [
        text(600, 85, "IRT combines flood depth and extent into block severity classes.", "label", "middle"),
        text(600, 130, "Fixed RP-100 lookup · class numbers and labels are IRT rules", "label", "middle", {"style": "font-weight:400"}),
        text(675, 169, "Block flood depth d (m)", "label", "middle"),
        text(675, 196, "Deeper", "label", "middle", {"style": "font-weight:400"}),
        arrow(300, 208, 1050, 208),
        text(55, 420, "Flooded area share e", "label", "middle", {"transform": "rotate(-90 55 420)"}),
        text(95, 420, "More extensive", "label", "middle", {"style": "font-weight:400", "transform": "rotate(-90 95 420)"}),
        arrow(118, 265, 118, 575),
    ]
    x0, y0, width, height = 300, 260, 150, 64
    for col, label in enumerate(depth_labels):
        body.append(text(x0 + (col + 0.5) * width, 242, label, "label", "middle", {"style": "font-weight:400"}))
    for row, label in enumerate(extent_labels):
        body.append(text(x0 - 20, y0 + (row + 0.5) * height + 6, label, "label", "end", {"style": "font-weight:400"}))
    for row, values in enumerate(matrix):
        for col, severity in enumerate(values):
            x, y = x0 + col * width, y0 + row * height
            fill = colors[severity]
            background = luminance(fill)
            foreground = max([COLORS["ink"], "#ffffff"], key=lambda color: (max(luminance(color), background) + 0.05) / (min(luminance(color), background) + 0.05))
            body.append(f'<g data-extent-class="{row + 1}" data-depth-class="{col + 1}" data-severity="{severity}">')
            body.append(rect(x, y, width, height, fill, "white", stroke_width=1.8))
            body.append(text(x + width / 2, y + 25, str(severity), "label", "middle", {"style": f"fill:{foreground}"}))
            body.append(text(x + width / 2, y + 50, names[severity], "label", "middle", {"style": f"fill:{foreground};font-weight:400"}))
            body.append('</g>')
    body.extend([
        rect(x0, y0, width * 5, height * 5, "none", COLORS["muted"], stroke_width=1.5),
        '<rect x="603" y="391" width="144" height="58" fill="none" stroke="#1f2933" stroke-width="4" data-worked-example="block"/>',
        line(600, 248, 750, 248, COLORS["ink"], 2),
        text(675, 624, "Example: depth 0.8 m + extent 8% → class 4 (High)", "label", "middle"),
        '<defs><pattern id="no-data-hatch" patternUnits="userSpaceOnUse" width="6" height="6" patternTransform="rotate(45)"><line x1="0" y1="0" x2="0" y2="6" stroke="#8b95a1" stroke-width="2"/></pattern></defs>',
        rect(100, 679, 30, 24, colors[1], COLORS["muted"], stroke_width=1),
        text(115, 698, "1", "label", "middle"),
        text(145, 698, "Covered, dry → class 1", "label", attrs={"style": "font-weight:400"}),
        rect(100, 725, 30, 24, "#f4f6f8", COLORS["muted"], stroke_width=1),
        rect(100, 725, 30, 24, "url(#no-data-hatch)", "none"),
        text(145, 744, "No source coverage → no data", "label", attrs={"style": "font-weight:400"}),
        text(100, 786, "Dry: no positive modelled flood depth", "label", attrs={"style": "font-weight:400"}),
        text(660, 678, "District example", "label"),
        text(660, 710, "Flooded area: class 2 = 10 km²; class 4 = 30 km²", "label", attrs={"style": "font-weight:400"}),
    ])
    classes, flooded_areas = [2, 4], [10, 30]
    district = sum(value * area for value, area in zip(classes, flooded_areas)) / sum(flooded_areas)
    body.extend([
        '<g data-district-example="flooded-area-weighted" data-classes="2,4" data-areas="10,30" data-result="3.5">',
        math_label(910, 749, rf"\frac{{2\times10+4\times30}}{{10+30}}={district:g}", f"(2 × 10 + 4 × 30) ÷ (10 + 30) = {district:g}", size=20),
        '</g>',
        text(660, 786, "A district index, not a new block class", "label", attrs={"style": "font-weight:400"}),
    ])
    return Svg(height=830).wrap(
        body,
        "Figure 10. IRT RP-100 flood severity matrix",
        "The fixed IRT block matrix combines depth and flooded-area share. Bounds explicitly "
        "include their upper limits. Numbers and class names accompany an ordered orange-red "
        "colour ramp. The outlined example has depth 0.8 m and extent 8 percent, giving class "
        "4, High. Depth and extent are distinct inputs; the lookup includes an asymmetric pair. "
        "Covered dry units receive class 1; missing source coverage stays no data. The district "
        "example weights block class 2 by 10 flooded square kilometres and class 4 by 30, "
        "giving a summary index of 3.5 rather than a new block class.",
    )


def figure_18() -> str:
    body: list[str] = []
    body.extend(box(50, 256, 210, 120, COLORS["light_blue"], COLORS["source"], "Inputs", ["future metric v", "1990-2010 baseline", "impact band [a,b]"]))
    lanes = [
        (325, 138, "S_abs", r"S_{\mathrm{abs}}", "p10-p90 cohort position", COLORS["source"], "#e7f2fb"),
        (325, 268, "S_chg", r"S_{\mathrm{chg}}", "change vs 1990-2010, then p10-p90", COLORS["process"], "#e4f7f4"),
        (325, 398, "S_imp", r"S_{\mathrm{imp}}", "clip((v-a)/(b-a)) x 100", COLORS["hazard"], "#fff2cc"),
    ]
    body.append(line(260, 316, 300, 316, COLORS["muted"], 2.0))
    body.append(line(300, 186, 300, 446, COLORS["muted"], 2.0))
    for x, y, title, title_tex, sub, stroke, fill in lanes:
        lens_center_y = y + 48
        body.append(arrow(300, lens_center_y, x, lens_center_y))
        body.extend(box(x, y, 250, 96, fill, stroke, title, [sub], radius=5, label_tex=title_tex))
        body.append(arrow(x + 250, lens_center_y, 610, lens_center_y))
    body.append(line(610, 186, 610, 446, COLORS["muted"], 2.0))
    body.append(arrow(610, 316, 640, 316))
    body.extend(
        box(
            640,
            250,
            225,
            132,
            COLORS["light_rose"],
            COLORS["output"],
            "One rule score S_r",
            ["lens-weighted mean", "available lenses only", "renormalized weights"],
            label_tex=r"\mathrm{One\ rule\ score}\ S_r",
        )
    )
    body.append(arrow(865, 316, 895, 316))
    body.append(line(895, 186, 895, 446, COLORS["grey"], 1.6, "6 5"))
    body.append(text(895, 126, "repeat per declared rule", "small", "middle"))
    repeated_rules = [
        (930, 150, "Rule 1 score", r"S_1,\ W_{r1}"),
        (930, 280, "Rule 2 score", r"S_2,\ W_{r2}"),
        (930, 410, "Rule 3 score", r"S_3,\ W_{r3}"),
    ]
    for x, y, label, subline_tex in repeated_rules:
        rule_center_y = y + 36
        body.append(arrow(895, rule_center_y, x, rule_center_y))
        body.extend(box(x, y, 150, 72, "#fff8e6", COLORS["hazard"], label, [], radius=5))
        body.append(math_label(x + 75, y + 51, subline_tex, subline_tex.replace("\\", ""), "small", "middle"))
        body.append(arrow(x + 150, rule_center_y, 1105, rule_center_y))
    body.append(line(1105, 186, 1105, 446, COLORS["muted"], 2.0))
    body.append(arrow(1105, 316, 1130, 316))
    body.append(f'<circle cx="1160" cy="316" r="30" fill="{COLORS["light_rose"]}" stroke="{COLORS["output"]}" stroke-width="2"/>')
    body.append(text(1160, 310, "Bundle", "label", "middle"))
    body.append(text(1160, 330, "composite", "small", "middle"))
    body.append(rect(60, 104, 230, 54, "#f4f6f8", COLORS["grey"], stroke_width=1.2, radius=4))
    body.append(text(72, 126, "Lens weights combine scores", "tiny"))
    body.append(text(72, 145, "inside a rule; rule weights form bundle.", "tiny"))
    return Svg().wrap(body, "FIG-18. Three-lens blended rule schematic", "Sectoral lens and rule aggregation schematic.")


def figure_19() -> str:
    body: list[str] = []
    x0, y0, w, h = 150, 145, 860, 410
    body.append(f'<rect x="{x0}" y="{y0}" width="{w}" height="{h}" fill="{COLORS["panel"]}" stroke="{COLORS["grid"]}"/>')
    body.append(f'<rect x="{x0 + 60}" y="{y0 + 35}" width="{(w - 100) / 3}" height="{h - 90}" fill="#eef3f8" opacity="0.55"/>')
    body.append(f'<rect x="{x0 + 60 + (40 - 35) / 15 * (w - 100)}" y="{y0 + 35}" width="{(45 - 40) / 15 * (w - 100)}" height="{h - 90}" fill="#fff2cc" opacity="0.48"/>')
    body.append(f'<rect x="{x0 + 60 + (45 - 35) / 15 * (w - 100)}" y="{y0 + 35}" width="{(50 - 45) / 15 * (w - 100)}" height="{h - 90}" fill="#fde2e7" opacity="0.42"/>')
    body.append(line(x0 + 60, y0 + h - 55, x0 + w - 40, y0 + h - 55, COLORS["muted"]))
    body.append(line(x0 + 60, y0 + 35, x0 + 60, y0 + h - 55, COLORS["muted"]))
    for s in [0, 25, 50, 75, 100]:
        yy = y0 + h - 55 - s / 100 * (h - 100)
        body.append(line(x0 + 60, yy, x0 + w - 40, yy, COLORS["grid"], 0.8))
        body.append(text(x0 + 50, yy + 4, str(s), "tiny", "end"))
    def xp(v: float) -> float:
        return x0 + 60 + (v - 35) / 15 * (w - 100)

    def yp(score: float) -> float:
        return y0 + h - 55 - score / 100 * (h - 100)

    a, b = 40, 45
    pts = [(xp(35), yp(0)), (xp(a), yp(0)), (xp(b), yp(100)), (xp(50), yp(100))]
    body.append(polyline(pts, COLORS["output"], 4.0))
    body.append(line(xp(a), yp(0), xp(a), yp(100), COLORS["hazard"], 1.8, "6 5"))
    body.append(line(xp(b), yp(0), xp(b), yp(100), COLORS["hazard"], 1.8, "6 5"))
    body.append(text(xp(a), y0 + h - 26, "onset a = 40 \u00b0C", "small", "middle"))
    body.append(text(xp(b), y0 + h - 26, "saturation b = 45 \u00b0C", "small", "middle"))
    body.append(text(x0 + w / 2, y0 + h + 22, "raw metric value v: TXx (\u00b0C)", "small", "middle"))
    body.append(text(x0 + 18, y0 + h / 2, "impact score S_imp", "small", "middle", attrs={"transform": f"rotate(-90 {x0 + 18} {y0 + h / 2})"}))
    body.append(rect(700, 200, 330, 88, "#fff8e6", COLORS["hazard"], stroke_width=1.8, radius=5, cls="flow-box"))
    body.append(text(865, 226, "Formula", "label", "middle", attrs={"data-box": "700,200,330,88"}))
    body.append(
        math_label(
            865,
            252,
            r"S_{\mathrm{imp}}=\mathrm{clip}\left(\frac{v-a}{b-a},0,1\right)\times100",
            "S_imp = clip((v - a)/(b - a), 0, 1) x 100",
            "small",
            "middle",
        )
    )
    body.append(text(520, 305, "linear ramp", "label", "middle"))
    body.append(text(268, 512, "score = 0", "small", "middle"))
    body.append(text(920, 162, "score = 100", "small", "middle"))
    return Svg().wrap(body, "FIG-19. Impact-band ramp", "Impact lens ramp schematic.")


def figure_20() -> str:
    body: list[str] = []
    lens = {"A - already hot": [90, 20, 100], "B - fast-warming": [20, 100, 40]}
    final = {"A - already hot": [76, 90], "B - fast-warming": [47, 20]}
    labels = [
        ("S_abs", r"S_{\mathrm{abs}}"),
        ("S_chg", r"S_{\mathrm{chg}}"),
        ("S_imp", r"S_{\mathrm{imp}}"),
    ]
    colors = [COLORS["source"], COLORS["process"], COLORS["hazard"]]
    # Panel A.
    body.append(f'<rect x="70" y="130" width="520" height="425" rx="6" fill="{COLORS["panel"]}" stroke="{COLORS["grid"]}"/>')
    body.append(text(330, 112, "Panel A: lens scores", "label", "middle"))
    body.append(line(125, 500, 555, 500, COLORS["muted"]))
    body.append(line(125, 210, 125, 500, COLORS["muted"]))
    for s in [0, 25, 50, 75, 100]:
        yy = 500 - s / 100 * 290
        body.append(line(125, yy, 555, yy, COLORS["grid"], 0.8))
        body.append(text(115, yy + 4, str(s), "tiny", "end"))
    x_positions = [180, 330, 480]
    for group_i, (district, vals) in enumerate(lens.items()):
        dx = 0 if group_i == 0 else 42
        for i, value in enumerate(vals):
            x = x_positions[i] + dx
            bh = value / 100 * 290
            body.append(f'<rect x="{x}" y="{500 - bh}" width="30" height="{bh}" fill="{colors[i]}"/>')
            body.append(text(x + 15, 500 - bh - 8, str(value), "tiny", "middle"))
    for i, (lab, tex) in enumerate(labels):
        body.append(math_label(x_positions[i] + 36, 528, tex, lab, "small", "middle"))
    body.append(text(185, 580, "A: TXx 45.5 deg C, anomaly +1.5 deg C", "small"))
    body.append(text(185, 604, "B: TXx 42.0 deg C, anomaly +3.5 deg C", "small"))
    # Panel B.
    body.append(f'<rect x="670" y="130" width="460" height="425" rx="6" fill="{COLORS["panel"]}" stroke="{COLORS["grid"]}"/>')
    body.append(text(900, 112, "Panel B: blended vs pure-absolute", "label", "middle"))
    body.append(line(725, 500, 1085, 500, COLORS["muted"]))
    body.append(line(725, 210, 725, 500, COLORS["muted"]))
    for s in [0, 25, 50, 75, 100]:
        yy = 500 - s / 100 * 290
        body.append(line(725, yy, 1085, yy, COLORS["grid"], 0.8))
        body.append(text(715, yy + 4, str(s), "tiny", "end"))
    groups = [(805, "A - already hot"), (970, "B - fast-warming")]
    for gx, district in groups:
        vals = final[district]
        for i, value in enumerate(vals):
            x = gx + i * 42
            bh = value / 100 * 290
            fill = COLORS["output"] if i == 0 else COLORS["grey"]
            body.append(f'<rect x="{x}" y="{500 - bh}" width="34" height="{bh}" fill="{fill}"/>')
            body.append(text(x + 17, 500 - bh - 8, str(value), "tiny", "middle"))
        body.append(text(gx + 38, 528, "A" if district.startswith("A") else "B", "small", "middle"))
    body.append(
        math_label(
            855,
            580,
            r"\mathrm{Blended}=0.40S_{\mathrm{abs}}+0.25S_{\mathrm{chg}}+0.35S_{\mathrm{imp}}",
            "Blended = 0.40*S_abs + 0.25*S_chg + 0.35*S_imp",
            "small",
            "middle",
        )
    )
    body.append(
        math_label(
            855,
            605,
            r"\mathrm{Impact\ band:}\ \mathrm{TXx}\ 40{-}45^\circ\mathrm{C};\ \mathrm{cohort}\ q_{10}/q_{90}:41{-}46^\circ\mathrm{C}\ \mathrm{and}\ +1.0/+3.5^\circ\mathrm{C}",
            "Impact band: TXx 40-45 deg C; cohort q10/q90: 41-46 deg C and +1.0/+3.5 deg C",
            "small",
            "middle",
        )
    )
    return Svg().wrap(body, "FIG-20. District A vs B lens worked example", "Worked example bar chart.")


FIGURES = {
    "fig_01_pipeline_flow.svg": figure_01,
    "fig_02_hazard_exposure_vulnerability_scope.svg": figure_02,
    "fig_05_temporal_coverage_analysis_windows.svg": figure_05,
    "fig_06_bcsd_schematic.svg": figure_06,
    "fig_08_district_block_resolution_zoom.svg": figure_08,
    "fig_09_admin_first_vs_grid_first.svg": figure_09,
    "fig_10_fractional_area_overlap_weights.svg": figure_10,
    "fig_11_temporal_aggregation_ensemble_chain.svg": figure_11,
    "fig_12_doy_percentile_threshold_curve.svg": figure_12,
    "fig_14_spi_derivation.svg": figure_14,
    "fig_15_jrc_rp100_severity_lookup_matrix.svg": figure_15,
    "fig_18_three_lens_blended_rule.svg": figure_18,
    "fig_19_impact_band_ramp.svg": figure_19,
    "fig_20_district_a_b_lens_example.svg": figure_20,
}


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _float_attr(node: ET.Element, name: str, default: float = 0.0) -> float:
    value = node.attrib.get(name)
    if value is None:
        return default
    try:
        return float(value)
    except ValueError:
        return default


def _canvas_size(root: ET.Element) -> tuple[float, float]:
    return _float_attr(root, "width", 1200.0), _float_attr(root, "height", 760.0)


def _view_box(root: ET.Element) -> tuple[float, float, float, float]:
    view_box = root.attrib.get("viewBox")
    if view_box:
        parts = [float(part) for part in view_box.replace(",", " ").split()]
        if len(parts) != 4:
            raise AssertionError(f"Invalid viewBox: {view_box!r}")
        return parts[0], parts[1], parts[2], parts[3]
    width, height = _canvas_size(root)
    return 0.0, 0.0, width, height


def _rects(root: ET.Element, cls: str) -> list[tuple[float, float, float, float]]:
    found: list[tuple[float, float, float, float]] = []
    for node in root.iter():
        if _local_name(node.tag) != "rect":
            continue
        if node.attrib.get("class") != cls:
            continue
        x = _float_attr(node, "x")
        y = _float_attr(node, "y")
        w = _float_attr(node, "width")
        h = _float_attr(node, "height")
        found.append((x, y, w, h))
    return found


def _overlap(a: tuple[float, float, float, float], b: tuple[float, float, float, float]) -> tuple[float, float]:
    ax, ay, aw, ah = a
    bx, by, bw, bh = b
    return max(0.0, min(ax + aw, bx + bw) - max(ax, bx)), max(0.0, min(ay + ah, by + bh) - max(ay, by))


def validate(svg: str, filename: str) -> None:
    root = ET.fromstring(svg)
    min_x, min_y, width, height = _view_box(root)
    max_x = min_x + width
    max_y = min_y + height

    backgrounds = [
        node
        for node in root.iter()
        if _local_name(node.tag) == "rect" and node.attrib.get("data-bg") == "canvas"
    ]
    if len(backgrounds) != 1:
        raise AssertionError(f"{filename}: expected one generator background rect")
    bg = backgrounds[0]
    bg_box = (_float_attr(bg, "x"), _float_attr(bg, "y"), _float_attr(bg, "width"), _float_attr(bg, "height"))
    if abs(bg_box[0] - min_x) > 0.1 or abs(bg_box[1] - min_y) > 0.1 or abs(bg_box[2] - width) > 0.1 or abs(bg_box[3] - height) > 0.1:
        raise AssertionError(f"{filename}: background rect does not match viewBox")

    for node in _iter_bounded_nodes(root, include_background=True):
        tag = _local_name(node.tag)
        if tag in {"rect", "circle", "line", "path", "polyline", "polygon", "text"}:
            bounds = _element_bounds(node)
            if bounds is not None and (
                bounds.left < min_x - 1.0
                or bounds.right > max_x + 1.0
                or bounds.top < min_y - 1.0
                or bounds.bottom > max_y + 1.0
            ):
                content = "".join(node.itertext()).strip()
                detail = f": {content!r}" if content else ""
                raise AssertionError(f"{filename}: {tag} outside viewBox{detail}")
        if tag == "text":
            content = "".join(node.itertext())
            raw_bounds = _text_bounds(node)
            box_meta = node.attrib.get("data-box")
            if box_meta:
                bx, by, bw, bh = [float(part) for part in box_meta.split(",")]
                if raw_bounds.left < bx + 8 or raw_bounds.right > bx + bw - 8:
                    raise AssertionError(f"{filename}: text exceeds box: {content!r}")
                y = _float_attr(node, "y")
                if y < by + 8 or y > by + bh - 6:
                    raise AssertionError(f"{filename}: text vertical extent exceeds box: {content!r}")

    boxes = _rects(root, "flow-box")
    for i, box_a in enumerate(boxes):
        for box_b in boxes[i + 1 :]:
            ox, oy = _overlap(box_a, box_b)
            if ox > 3 and oy > 3:
                raise AssertionError(f"{filename}: flow boxes overlap by {(ox, oy)}")


def export_png(svg_path: Path) -> None:
    try:
        import cairosvg  # type: ignore[import-not-found]
    except ImportError:
        print(f"PNG export skipped for {svg_path.name}: install cairosvg or run `rsvg-convert -w 2400 {svg_path.name} -o {svg_path.with_suffix('.png').name}`")
        return
    cairosvg.svg2png(url=str(svg_path), write_to=str(svg_path.with_suffix(".png")), output_width=2400)


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--png", action="store_true", help="Also export PNG previews next to the generated SVGs.")
    args = parser.parse_args(argv)
    for filename, builder in FIGURES.items():
        path = OUT_DIR / filename
        svg = builder()
        validate(svg, filename)
        path.write_text(svg, encoding="utf-8", newline="\n")
        if args.png:
            export_png(path)
        try:
            display_path = path.relative_to(Path.cwd())
        except ValueError:
            display_path = path
        print(display_path)


if __name__ == "__main__":
    main()
