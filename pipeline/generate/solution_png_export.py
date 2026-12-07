import sys as _sys
from pathlib import Path as _BootPath
_boot = _BootPath(__file__).resolve().parent
while _boot.name != "pipeline" and _boot != _boot.parent:
    _boot = _boot.parent
if str(_boot) not in _sys.path:
    _sys.path.insert(0, str(_boot))
import repo_root as _repo_root
_repo_root.install()

"""Export svg_code column content (markdown + SVG) to PNG.

Same pipeline as app.py "Download full column (PNG)":
Playwright + MathJax first, PyMuPDF stacked fallback.
"""

import base64
import html as html_module
import html.entities as html_entities
import io
import logging
import math
import os
import re
import struct
import tempfile
import warnings
from contextlib import contextmanager, redirect_stderr
from io import StringIO
from pathlib import Path

import fitz
import markdown as md
import pandas as pd

if hasattr(fitz, "TOOLS") and hasattr(fitz.TOOLS, "mupdf_display_errors"):
    fitz.TOOLS.mupdf_display_errors(False)

logging.getLogger("matplotlib.mathtext").setLevel(logging.ERROR)

_XML_NAMED_ENTITIES = frozenset({"amp", "lt", "gt", "quot", "apos"})


def sanitize_svg_xml_entities(svg_string: str) -> str:
    """Convert HTML named entities (e.g. &mu;) to Unicode for valid XML/SVG."""
    if not svg_string:
        return svg_string

    def replace_entity(match: re.Match[str]) -> str:
        name = match.group(1)
        if name in _XML_NAMED_ENTITIES:
            return match.group(0)
        codepoint = html_entities.name2codepoint.get(name)
        if codepoint is not None:
            return chr(codepoint)
        return match.group(0)

    return re.sub(r"&([a-zA-Z][a-zA-Z0-9]+);", replace_entity, svg_string)

_UNICODE_FONT_NAME = "uni"
_UNICODE_FONT_CANDIDATES = (
    # Broad coverage (Latin, Greek, superscripts, Devanagari, symbols) — must come
    # before Devanagari-only fonts or Δ⁹-style biology text renders as □ blocks.
    "/Library/Fonts/Arial Unicode.ttf",
    "/System/Library/Fonts/Supplemental/Arial Unicode.ttf",
    "/usr/share/fonts/truetype/noto/NotoSans-Regular.ttf",
    "/usr/share/fonts/opentype/noto/NotoSans-Regular.ttf",
    # Ubuntu/EC2 default; draws ² √ ≥ when Noto is not installed.
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    "/System/Library/Fonts/Supplemental/Devanagari Sangam MN.ttc",
    "/System/Library/Fonts/Supplemental/DevanagariMT.ttc",
)


def _resolve_unicode_font_path() -> str | None:
    for path in _UNICODE_FONT_CANDIDATES:
        if os.path.isfile(path):
            return path
    return None


UNICODE_FONT_PATH = _resolve_unicode_font_path()

_UNICODE_SUBSCRIPT = str.maketrans("₀₁₂₃₄₅₆₇₈₉", "0123456789")
_UNICODE_SUPERSCRIPT = str.maketrans("⁰¹²³⁴⁵⁶⁷⁸⁹", "0123456789")


def require_unicode_font() -> str:
    """Fail loudly if PNG/SVG export would silently fall back to system-ui (tofu glyphs)."""
    global UNICODE_FONT_PATH
    path = _resolve_unicode_font_path()
    UNICODE_FONT_PATH = path
    if path:
        print(f"[fonts] UNICODE_FONT_PATH={path}", flush=True)
        return path
    tried = ", ".join(_UNICODE_FONT_CANDIDATES)
    raise RuntimeError(
        "No Unicode TTF for SVG/PNG export (Noto/DejaVu/Liberation). "
        "Install: sudo apt-get install -y fonts-noto-core fonts-dejavu-core. "
        f"Tried: {tried}"
    )


def build_export_font_face_css() -> str:
    """Embed a local full-Unicode font for Playwright HTML export."""
    if not UNICODE_FONT_PATH:
        return ""
    font_url = Path(UNICODE_FONT_PATH).resolve().as_posix()
    return f"""
@font-face {{
  font-family: "Export Unicode";
  src: url("file://{font_url}") format("truetype");
  font-weight: 100 900;
  font-style: normal;
}}
"""


def export_font_family() -> str:
    if UNICODE_FONT_PATH:
        return (
            '"Export Unicode", ui-sans-serif, system-ui, -apple-system, '
            '"Segoe UI", sans-serif'
        )
    return 'ui-sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif'


SVG_EXPORT_FONT_NAME = "Export Unicode"

_SYMBOL_ASCII_FALLBACKS = {
    "→": "->",
    "←": "<-",
    "↑": "^",
    "↓": "v",
    "⇒": "=>",
    "⇐": "<=",
}


def svg_text_bodies(svg_string: str) -> list[str]:
    return re.findall(
        r"<(?:text|tspan)\b[^>]*>([^<]*)</(?:text|tspan)>",
        svg_string,
        flags=re.IGNORECASE,
    )


def svg_needs_export_font(svg_string: str) -> bool:
    return any(any(ord(ch) > 127 for ch in body) for body in svg_text_bodies(svg_string))


def build_svg_embedded_font_css() -> str:
    if not UNICODE_FONT_PATH:
        return ""
    font_url = Path(UNICODE_FONT_PATH).resolve().as_posix()
    return f"""
<style type="text/css"><![CDATA[
@font-face {{
  font-family: "{SVG_EXPORT_FONT_NAME}";
  src: url("file://{font_url}") format("truetype");
  font-weight: 100 900;
  font-style: normal;
}}
text, tspan {{
  font-family: "{SVG_EXPORT_FONT_NAME}", "Arial Unicode MS", sans-serif !important;
}}
]]></style>"""


def inject_svg_export_font(svg_string: str) -> str:
    """Embed a full-Unicode font for SVG <text> (→, √, ², etc.) in PNG export."""
    if not svg_needs_export_font(svg_string):
        return svg_string
    if not UNICODE_FONT_PATH:
        return _apply_symbol_ascii_fallbacks(svg_string)
    css = build_svg_embedded_font_css()
    if not css.strip():
        return svg_string
    if re.search(r"<defs\b", svg_string, re.IGNORECASE):
        return re.sub(
            r"(<defs\b[^>]*>)",
            r"\1" + css,
            svg_string,
            count=1,
            flags=re.IGNORECASE,
        )
    return re.sub(
        r"(<svg\b[^>]*>)",
        rf"\1<defs>{css}</defs>",
        svg_string,
        count=1,
        flags=re.IGNORECASE,
    )


def _apply_symbol_ascii_fallbacks(svg_string: str) -> str:
    def replace_body(match):
        open_tag, body, close_tag = match.group(1), match.group(2), match.group(3)
        for symbol, ascii_text in _SYMBOL_ASCII_FALLBACKS.items():
            body = body.replace(symbol, ascii_text)
        return f"{open_tag}{body}{close_tag}"

    return re.sub(
        r"(<(?:text|tspan)\b[^>]*>)([^<]*)(</(?:text|tspan)>)",
        replace_body,
        svg_string,
        flags=re.IGNORECASE,
    )


_EXPORT_FONT_FACE_CSS = build_export_font_face_css()
_EXPORT_FONT_FAMILY = export_font_family()


def text_needs_unicode_font(text: str) -> bool:
    return any(ord(char) > 127 for char in str(text))


def math_needs_text_fallback(latex: str) -> bool:
    return text_needs_unicode_font(latex)


@contextmanager
def _silence_mupdf_stderr():
    """Hide MuPDF/Chromium SVG parser noise (invalid path 'C' commands)."""
    buffer = StringIO()
    with redirect_stderr(buffer):
        yield


def ensure_unicode_font(page) -> str | None:
    if not UNICODE_FONT_PATH:
        return None
    # Always embed on the current page. Caching by id(page) breaks after the page
    # object is GC'd and its id is reused on a later export.
    page.insert_font(fontname=_UNICODE_FONT_NAME, fontfile=UNICODE_FONT_PATH)
    return _UNICODE_FONT_NAME

def strip_code_fence(svg_code):
    if svg_code is None or pd.isna(svg_code):
        return ""
    text = str(svg_code).strip()
    if text.startswith("```"):
        if "\n" in text:
            text = text.split("\n", 1)[1]
        if text.endswith("```"):
            text = text.rsplit("```", 1)[0]
    return text.strip()


_BROKEN_SVG_OPEN_TAG_RE = re.compile(r"<\s+svg\b", re.IGNORECASE)


def repair_broken_svg_open_tags(text: str) -> str:
    """Fix Vertex/Gemini split-token artifact: '<' + 'svg...' stored as '< svg'."""
    if not text or not _BROKEN_SVG_OPEN_TAG_RE.search(text):
        return text
    return _BROKEN_SVG_OPEN_TAG_RE.sub("<svg", text)


def _svg_strings_in_cleaned_pcm_text(cleaned: str) -> list[str]:
    return [content for kind, content in split_svg_blocks(cleaned) if kind == "svg"]


def prepare_pcm_svg_code_for_parse(svg_code) -> str:
    """Strip fences and repair open tags only when normal parsing finds zero <svg> blocks.

    Valid ``<svg`` markup is never modified. Repair runs only when the body looks like
    SVG (contains ``</svg>``) but opening tags use the broken ``< svg`` form.
    """
    cleaned = strip_code_fence(svg_code)
    if not cleaned:
        return ""
    if _svg_strings_in_cleaned_pcm_text(cleaned):
        return cleaned
    if "</svg>" not in cleaned.lower() or not _BROKEN_SVG_OPEN_TAG_RE.search(cleaned):
        return cleaned
    repaired = repair_broken_svg_open_tags(cleaned)
    if _svg_strings_in_cleaned_pcm_text(repaired):
        return repaired
    return cleaned


def parse_dimension(value):
    """Parse a length. Gemini often inserts a newline inside a number (`15\\n8`)."""
    text = re.sub(r"[\n\r\t]+", "", str(value or "")).strip()
    match = re.match(r"([0-9]+(?:\.[0-9]+)?)", text)
    if match:
        return float(match.group(1))
    return None


def collapse_wrapped_integers_in_quoted_values(svg_string: str) -> str:
    """Join a wrapped integer or hex color inside one quoted value.

    `15\\n8` → `158` (never `15.8`). `#\\nffffff` → `#ffffff`.
    """

    def _fix_quoted(match: re.Match[str]) -> str:
        quote, inner = match.group(1), match.group(2)
        inner = re.sub(r"(\d)[\n\r\t]+(\d)", r"\1\2", inner)
        inner = re.sub(r"(#[0-9A-Fa-f]*)[\n\r\t]+([0-9A-Fa-f]+)", r"\1\2", inner)
        return f"={quote}{inner}{quote}"

    return re.sub(r'=(["\'])([^"\']*)\1', _fix_quoted, svg_string)


def sanitize_svg_tag_whitespace(svg_string: str) -> str:
    """Collapse newlines inside tags and rejoin split attribute names (`marker` + `Height`)."""

    def _fix_tag(match: re.Match[str]) -> str:
        tag = match.group(0)
        tag = re.sub(
            r"([A-Za-z][A-Za-z0-9:_-]*)\s+([A-Z][A-Za-z0-9:_-]*)(\s*=)",
            r"\1\2\3",
            tag,
        )
        tag = re.sub(r"\s+", " ", tag)
        return tag

    return re.sub(r"<[^>]+>", _fix_tag, svg_string, flags=re.DOTALL)


def sanitize_svg_for_materialize(svg_string: str) -> str:
    """Deterministic Gemini-XML cleanup before dimension math and Chromium."""
    text = str(svg_string or "")
    text = collapse_wrapped_integers_in_quoted_values(text)
    text = sanitize_svg_tag_whitespace(text)
    return text


class MaterializePngError(ValueError):
    """Stable materialize failure. `code` is written to pcm_materialize_error."""

    def __init__(self, code: str, detail: str = "", png_bytes: bytes | None = None):
        self.code = code
        self.detail = (detail or "").strip()
        self.png_bytes = png_bytes
        message = f"{code}: {self.detail}" if self.detail else code
        super().__init__(message)


class PlaywrightSvgRenderError(RuntimeError):
    def __init__(self, message: str, console_lines: list[str] | None = None):
        super().__init__(message)
        self.console_lines = console_lines or []


def is_chromium_launch_error(exc: BaseException) -> bool:
    """True only when Chromium cannot start. Invalid Gemini XML must not take this path."""
    text = str(exc).lower()
    return any(
        needle in text
        for needle in (
            "executable doesn't exist",
            "browsertype.launch",
            "failed to launch browser",
            "chromium revision is not downloaded",
            "looks like playwright was just installed",
        )
    )


def classify_png_sanity_failure(msg: str) -> str:
    text = (msg or "").lower()
    if "too small" in text:
        return "png_too_small"
    if "black" in text:
        return "png_all_black"
    return "png_blank_white"


def classify_playwright_exception(
    exc: BaseException, console_lines: list[str] | None = None
) -> str:
    blob = " ".join(console_lines or []) + " " + str(exc)
    if re.search(
        r"attribute d|expected number|invalid path data|parse.*\bd\b",
        blob,
        flags=re.IGNORECASE,
    ):
        return "path_d_invalid"
    return "xml_unparsed"


def extract_svg_dimensions(svg_code):
    tag_match = re.search(r"<svg[^>]*>", svg_code, re.IGNORECASE)
    if not tag_match:
        return None, None
    tag = tag_match.group(0)
    width = height = None
    view_box_width = view_box_height = None

    view_box_match = re.search(r'viewBox=["\']([^"\']+)', tag, re.IGNORECASE)
    if view_box_match:
        parts = re.sub(r"[\n\r\t]+", " ", view_box_match.group(1).replace(",", " ")).split()
        if len(parts) == 4:
            view_box_width = parse_dimension(parts[2])
            view_box_height = parse_dimension(parts[3])

    width_match = re.search(r'width=["\']([^"\']+)', tag, re.IGNORECASE)
    if width_match:
        raw_width = width_match.group(1).strip()
        if not raw_width.endswith("%") and raw_width.lower() != "auto":
            width = parse_dimension(raw_width)

    height_match = re.search(r'height=["\']([^"\']+)', tag, re.IGNORECASE)
    if height_match:
        raw_height = height_match.group(1).strip()
        if not raw_height.endswith("%") and raw_height.lower() != "auto":
            height = parse_dimension(raw_height)

    if width is None:
        width = view_box_width
    if height is None:
        height = view_box_height
    return width, height


def extract_svg_height(svg_code):
    _, height = extract_svg_dimensions(svg_code)
    return height


_SVG_STYLE_PROP_MAP = {
    "fill": "fill",
    "font-size": "font-size",
    "font-weight": "font-weight",
    "font-family": "font-family",
    "font-style": "font-style",
    "stroke": "stroke",
    "stroke-width": "stroke-width",
    "stroke-dasharray": "stroke-dasharray",
    "opacity": "opacity",
}

_INLINE_CLASS_TAG_RE = re.compile(
    r"<(?:text|tspan|rect|path|circle|line|polyline|polygon|g)\b[^>]*?(?:/>|>)",
    flags=re.IGNORECASE,
)
_RGBA_PAINT_ATTR_RE = re.compile(
    r'(fill|stroke)="rgba\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*,\s*([0-9.]+)\s*\)"',
    flags=re.IGNORECASE,
)


def _parse_svg_class_rules(svg_string: str) -> dict[str, dict[str, str]]:
    rules: dict[str, dict[str, str]] = {}
    for block in re.findall(r"<style[^>]*>([\s\S]*?)</style>", svg_string, re.IGNORECASE):
        for match in re.finditer(r"\.([a-zA-Z0-9_-]+)\s*\{([^}]*)\}", block):
            props: dict[str, str] = {}
            for chunk in match.group(2).split(";"):
                chunk = chunk.strip()
                if ":" not in chunk:
                    continue
                key, value = chunk.split(":", 1)
                props[key.strip().lower()] = value.strip()
            if props:
                rules[match.group(1)] = props
    return rules


def _escape_svg_attr(value: str) -> str:
    return (
        str(value)
        .replace("&", "&amp;")
        .replace('"', "&quot;")
    )


def inline_svg_class_styles(svg_string: str) -> str:
    """Copy embedded CSS class rules onto SVG nodes for non-browser renderers."""
    rules = _parse_svg_class_rules(svg_string)
    if not rules:
        return svg_string

    def inline_tag(match):
        tag = match.group(0)
        class_match = re.search(r'\bclass=["\']([^"\']+)["\']', tag, re.IGNORECASE)
        if not class_match:
            return tag
        merged: dict[str, str] = {}
        for cls in class_match.group(1).split():
            merged.update(rules.get(cls, {}))
        if not merged:
            return tag
        self_closing = tag.rstrip().endswith("/>")
        attrs = tag[:-2].rstrip() if self_closing else tag[:-1]
        for css_key, css_val in merged.items():
            svg_attr = _SVG_STYLE_PROP_MAP.get(css_key)
            if not svg_attr or re.search(rf"\b{re.escape(svg_attr)}=", attrs, re.IGNORECASE):
                continue
            attrs += f' {svg_attr}="{_escape_svg_attr(css_val)}"'
        return attrs + (" />" if self_closing else ">")

    return _INLINE_CLASS_TAG_RE.sub(inline_tag, svg_string)


def _parse_viewbox_tuple(svg_string: str) -> tuple[float, float, float, float]:
    tag_match = re.search(r"<svg[^>]*>", svg_string, flags=re.IGNORECASE)
    if not tag_match:
        width, height = extract_svg_dimensions(svg_string)
        return 0.0, 0.0, float(width or 600), float(height or 400)
    tag = tag_match.group(0)
    view_box_match = re.search(r'viewBox=["\']([^"\']+)', tag, flags=re.IGNORECASE)
    if view_box_match:
        parts = re.sub(r"[\n\r\t]+", " ", view_box_match.group(1).replace(",", " ")).split()
        if len(parts) == 4:
            parsed = [parse_dimension(part) for part in parts]
            if all(p is not None for p in parsed):
                return tuple(float(p) for p in parsed)
    width, height = extract_svg_dimensions(svg_string)
    return 0.0, 0.0, float(width or 600), float(height or 400)


def _plain_text_from_svg_text_body(body: str) -> str:
    return re.sub(r"<[^>]+>", "", body or "").strip()


def _parse_svg_rotate_transform(attrs: str) -> tuple[float, float, float] | None:
    """Return (angle_deg, origin_x, origin_y) from the first rotate() in transform."""
    transform_match = re.search(
        r'\btransform=["\']([^"\']+)["\']',
        attrs,
        flags=re.IGNORECASE,
    )
    if not transform_match:
        return None
    rotate_match = re.search(
        r'rotate\s*\(\s*([^)]+)\)',
        transform_match.group(1),
        flags=re.IGNORECASE,
    )
    if not rotate_match:
        return None
    parts = [
        part
        for part in re.sub(r"[\n\r\t]+", " ", rotate_match.group(1).replace(",", " ")).split()
        if part
    ]
    if not parts:
        return None
    angle = parse_dimension(parts[0])
    if angle is None:
        return None
    origin_x = parse_dimension(parts[1]) if len(parts) > 1 else 0.0
    origin_y = parse_dimension(parts[2]) if len(parts) > 2 else 0.0
    return angle, float(origin_x or 0.0), float(origin_y or 0.0)


def _rotate_svg_point(
    px: float,
    py: float,
    origin_x: float,
    origin_y: float,
    angle_deg: float,
) -> tuple[float, float]:
    radians = math.radians(angle_deg)
    cos_a = math.cos(radians)
    sin_a = math.sin(radians)
    dx = px - origin_x
    dy = py - origin_y
    return (
        origin_x + dx * cos_a - dy * sin_a,
        origin_y + dx * sin_a + dy * cos_a,
    )


def _estimate_svg_text_bounds(attrs: str, plain_text: str) -> tuple[float, float, float, float]:
    x_match = re.search(r'\bx=["\']([^"\']+)["\']', attrs, flags=re.IGNORECASE)
    y_match = re.search(r'\by=["\']([^"\']+)["\']', attrs, flags=re.IGNORECASE)
    if not x_match or not y_match or not plain_text:
        return 0.0, 0.0, 0.0, 0.0
    x = parse_dimension(x_match.group(1))
    y = parse_dimension(y_match.group(1))
    if x is None or y is None:
        return 0.0, 0.0, 0.0, 0.0
    anchor_match = re.search(r'text-anchor=["\']([^"\']+)["\']', attrs, flags=re.IGNORECASE)
    anchor = anchor_match.group(1).strip().lower() if anchor_match else "start"
    font_size_match = re.search(r'font-size=["\']([^"\']+)["\']', attrs, flags=re.IGNORECASE)
    font_size = parse_dimension(font_size_match.group(1)) if font_size_match else 12.0
    if not font_size or font_size <= 0:
        font_size = 12.0

    width = max(len(plain_text), 1) * font_size * 0.58
    if anchor == "end":
        left, right = x - width, x
    elif anchor == "middle":
        left, right = x - width / 2, x + width / 2
    else:
        left, right = x, x + width
    top = y - font_size * 0.85
    bottom = y + font_size * 0.25

    rotate = _parse_svg_rotate_transform(attrs)
    if rotate is None or abs(rotate[0] % 360) < 1e-6:
        return left, top, right, bottom

    angle_deg, origin_x, origin_y = rotate
    corners = (
        _rotate_svg_point(left, top, origin_x, origin_y, angle_deg),
        _rotate_svg_point(right, top, origin_x, origin_y, angle_deg),
        _rotate_svg_point(right, bottom, origin_x, origin_y, angle_deg),
        _rotate_svg_point(left, bottom, origin_x, origin_y, angle_deg),
    )
    xs = [point[0] for point in corners]
    ys = [point[1] for point in corners]
    return min(xs), min(ys), max(xs), max(ys)


VIEWBOX_EXPAND_MAX_SIDE = 48.0


def expand_svg_viewbox_for_export(svg_string: str, padding: float = 16.0) -> str:
    """Pad SVG viewBox so end-anchored / overflowing labels are included in PNG export."""
    tag_match = re.search(r"<svg[^>]*>", svg_string, flags=re.IGNORECASE)
    if not tag_match:
        return svg_string

    vx, vy, vw, vh = _parse_viewbox_tuple(svg_string)
    min_x, min_y = vx, vy
    max_x, max_y = vx + vw, vy + vh

    for match in re.finditer(
        r"<text\b([^>]*)>([\s\S]*?)</text>",
        svg_string,
        flags=re.IGNORECASE,
    ):
        plain_text = _plain_text_from_svg_text_body(match.group(2))
        if not plain_text:
            continue
        left, top, right, bottom = _estimate_svg_text_bounds(match.group(1), plain_text)
        if right <= left:
            continue
        min_x = min(min_x, left)
        min_y = min(min_y, top)
        max_x = max(max_x, right)
        max_y = max(max_y, bottom)

    # Guessed label boxes can be far too wide (520→719). Cap extra per side.
    max_side = max(float(padding), VIEWBOX_EXPAND_MAX_SIDE)
    want_vx = min(vx, min_x - padding)
    want_vy = min(vy, min_y - padding)
    want_right = max(vx + vw, max_x + padding)
    want_bottom = max(vy + vh, max_y + padding)
    new_vx = max(vx - max_side, want_vx)
    new_vy = max(vy - max_side, want_vy)
    new_right = min(vx + vw + max_side, want_right)
    new_bottom = min(vy + vh + max_side, want_bottom)
    new_vw = new_right - new_vx
    new_vh = new_bottom - new_vy

    if (
        abs(new_vx - vx) < 0.5
        and abs(new_vy - vy) < 0.5
        and abs(new_vw - vw) < 0.5
        and abs(new_vh - vh) < 0.5
    ):
        return normalize_svg_for_export(svg_string)

    old_tag = tag_match.group(0)
    new_tag = old_tag
    view_box_value = f"{new_vx:g} {new_vy:g} {new_vw:g} {new_vh:g}"
    if re.search(r'viewBox=["\']', new_tag, flags=re.IGNORECASE):
        new_tag = re.sub(
            r'viewBox=["\'][^"\']*["\']',
            f'viewBox="{view_box_value}"',
            new_tag,
            count=1,
            flags=re.IGNORECASE,
        )
    else:
        new_tag = new_tag.replace("<svg", f'<svg viewBox="{view_box_value}"', 1)

    width_value = str(int(round(new_vw)))
    height_value = str(int(round(new_vh)))
    if re.search(r'width=["\']', new_tag, flags=re.IGNORECASE):
        new_tag = re.sub(
            r'width=["\'][^"\']*["\']',
            f'width="{width_value}"',
            new_tag,
            count=1,
            flags=re.IGNORECASE,
        )
    if re.search(r'height=["\']', new_tag, flags=re.IGNORECASE):
        new_tag = re.sub(
            r'height=["\'][^"\']*["\']',
            f'height="{height_value}"',
            new_tag,
            count=1,
            flags=re.IGNORECASE,
        )

    return svg_string[: tag_match.start()] + new_tag + svg_string[tag_match.end() :]


def _png_or_sanity_error(png_bytes: bytes) -> bytes:
    sanity_ok, sanity_msg = validate_png_render_sanity(png_bytes)
    if not sanity_ok:
        raise MaterializePngError(
            classify_png_sanity_failure(sanity_msg),
            sanity_msg,
            png_bytes=png_bytes,
        )
    return png_bytes


def render_svg_png_judge_pixels(
    svg_string,
    scale: float = 2.0,
    *,
    browser=None,
    padding: float | None = 16.0,
) -> bytes:
    """Playwright PNG that passes sanity is the only success. Fitz if Chromium cannot start."""
    prepared = sanitize_svg_for_materialize(svg_string)
    prepared = normalize_svg_for_export(prepared)
    if padding is not None:
        prepared = expand_svg_viewbox_for_export(prepared, padding=padding)
    try:
        return _png_or_sanity_error(
            svg_to_png_bytes_playwright(prepared, scale, browser=browser)
        )
    except MaterializePngError:
        raise
    except Exception as exc:
        if is_chromium_launch_error(exc):
            try:
                return _png_or_sanity_error(svg_to_png_bytes_fitz(prepared, scale))
            except MaterializePngError:
                raise
            except Exception:
                raise MaterializePngError("chromium_missing", str(exc)[:300]) from exc
        console = getattr(exc, "console_lines", None)
        raise MaterializePngError(
            classify_playwright_exception(exc, console),
            str(exc)[:300],
        ) from exc


def svg_to_png_bytes_padded(
    svg_string,
    scale: float = 2.0,
    padding: float | None = 16.0,
    *,
    browser=None,
) -> bytes:
    """Render SVG to PNG. Default 16px viewBox expand for overflowing labels."""
    return render_svg_png_judge_pixels(
        svg_string, scale, browser=browser, padding=padding
    )


def _convert_rgba_paint_attrs(svg_string: str) -> str:
    """Convert rgba() fills/strokes to hex + opacity attrs (Fitz cannot parse rgba())."""

    def _replace(match):
        attr, red, green, blue, alpha = match.groups()
        color = f"#{int(red):02x}{int(green):02x}{int(blue):02x}"
        opacity_attr = "fill-opacity" if attr.lower() == "fill" else "stroke-opacity"
        return f'{attr}="{color}" {opacity_attr}="{alpha}"'

    return _RGBA_PAINT_ATTR_RE.sub(_replace, svg_string)


def harden_svg_for_mupdf(svg_string: str) -> str:
    """Make SVG patterns/gradients render correctly in PyMuPDF (Fitz).

    MuPDF often paints ``url(#pattern)`` and ``url(#gradient)`` fills as black.
    """
    svg_string = _convert_rgba_paint_attrs(svg_string)
    svg_string = re.sub(
        r'\sfilter=["\']url\(#([^"\']+)\)["\']',
        "",
        svg_string,
        flags=re.IGNORECASE,
    )

    pattern_ids = set(
        re.findall(
            r"<pattern\b[^>]*\bid=[\"']([^\"']+)[\"']",
            svg_string,
            flags=re.IGNORECASE,
        )
    )
    for pattern_id in pattern_ids:
        svg_string = re.sub(
            rf"fill=[\"']url\(#{re.escape(pattern_id)}\)[\"']",
            'fill="#f1f5f9"',
            svg_string,
            flags=re.IGNORECASE,
        )

    svg_string = re.sub(
        r"\sstop-opacity=[\"'][^\"']*[\"']",
        "",
        svg_string,
        flags=re.IGNORECASE,
    )

    for match in re.finditer(
        r"<linearGradient\b[^>]*\bid=[\"']([^\"']+)[\"'][^>]*>([\s\S]*?)</linearGradient>",
        svg_string,
        flags=re.IGNORECASE,
    ):
        gradient_id = match.group(1)
        body = match.group(2)
        stop_match = re.search(
            r"stop-color=[\"']([^\"']+)[\"']",
            body,
            flags=re.IGNORECASE,
        )
        color = stop_match.group(1) if stop_match else "#38bdf8"
        svg_string = re.sub(
            rf"fill=[\"']url\(#{re.escape(gradient_id)}\)[\"']",
            f'fill="{color}" fill-opacity="0.28"',
            svg_string,
            flags=re.IGNORECASE,
        )

    return svg_string


def preflight_svg_export(svg_string: str) -> tuple[bool, str]:
    """Verify normalized SVG opens in Fitz before rasterizing."""
    if not str(svg_string or "").strip():
        return False, "empty SVG"
    try:
        normalized = harden_svg_for_mupdf(normalize_svg_for_export(svg_string))
        document = fitz.open(stream=normalized.encode("utf-8"), filetype="svg")
        try:
            page_rect = document[0].rect
            if page_rect.width <= 0 or page_rect.height <= 0:
                return False, "SVG has zero dimensions"
        finally:
            document.close()
        return True, "ok"
    except Exception as exc:
        return False, str(exc)


def validate_png_render_sanity(png_bytes: bytes) -> tuple[bool, str]:
    """Reject PNGs that look like broken Fitz pattern/gradient renders."""
    import io

    import numpy as np
    from PIL import Image

    if len(png_bytes) < 500:
        return False, f"PNG too small ({len(png_bytes)} bytes)"

    img = Image.open(io.BytesIO(png_bytes)).convert("RGB")
    arr = np.array(img)
    height, width = arr.shape[:2]
    if height < 32 or width < 32:
        return False, f"PNG dimensions too small ({width}x{height})"

    margin = max(3, min(height, width) // 25)

    def dark_fraction(region) -> float:
        mask = (region[:, :, 0] < 40) & (region[:, :, 1] < 40) & (region[:, :, 2] < 40)
        return float(mask.mean())

    corners = np.vstack(
        [
            arr[:margin, :margin].reshape(-1, 3),
            arr[:margin, -margin:].reshape(-1, 3),
            arr[-margin:, :margin].reshape(-1, 3),
            arr[-margin:, -margin:].reshape(-1, 3),
        ]
    )
    center = arr[height // 4 : 3 * height // 4, width // 4 : 3 * width // 4]
    corner_mean = corners.mean(axis=0)
    center_dark = dark_fraction(center)
    overall_dark = dark_fraction(arr)

    if corner_mean.min() > 170 and center_dark > 0.30:
        return False, f"suspect black plot region (center dark {center_dark:.0%})"
    if overall_dark > 0.92:
        return False, "PNG is almost entirely black"
    white = (arr > 250).all(axis=2)
    white_frac = float(white.mean())
    ink_pixels = int((~white).sum())
    # Sparse line diagrams sit on a white page (>98% near-white) but still have ink.
    # Reject only empty canvases, not force/orbit figures with 10k+ ink pixels.
    if white_frac > 0.98 and ink_pixels < 2000:
        return False, "PNG is almost entirely blank white"
    return True, "ok"


def run_pcm_render_sanity_checks(svg_strings: dict[int, str]) -> pd.DataFrame:
    """Render a small {row_index: svg} map via Playwright and report pass/fail."""
    rows = []
    for row_index, svg_string in svg_strings.items():
        row = {"row": row_index, "preflight": "skipped"}
        try:
            png_bytes = svg_to_png_bytes(svg_string)
            ok, msg = validate_png_render_sanity(png_bytes)
            row["render"] = "ok"
            row["sanity"] = msg
            row["bytes"] = len(png_bytes)
            row["status"] = "pass" if ok else "fail"
        except MaterializePngError as exc:
            row["render"] = exc.code
            row["sanity"] = str(exc)
            row["status"] = "fail"
        except Exception as exc:
            row["render"] = str(exc)
            row["sanity"] = "fail"
            row["status"] = "fail"
        rows.append(row)
    return pd.DataFrame(rows)


def normalize_svg_for_export(svg_string):
    svg_string = sanitize_svg_for_materialize(svg_string)
    svg_string = sanitize_svg_xml_entities(svg_string)
    svg_string = inline_svg_class_styles(svg_string)
    tag_match = re.search(r"<svg[^>]*>", svg_string, re.IGNORECASE)
    if not tag_match:
        return svg_string

    old_tag = tag_match.group(0)
    width, height = extract_svg_dimensions(svg_string)
    if not width or width <= 0:
        width = 600
    if not height or height <= 0:
        height = 400

    width_value = str(int(round(width)))
    height_value = str(int(round(height)))
    new_tag = old_tag
    if re.search(r'width=["\']', new_tag, re.IGNORECASE):
        new_tag = re.sub(
            r'width=["\'][^"\']*["\']',
            f'width="{width_value}"',
            new_tag,
            count=1,
            flags=re.IGNORECASE,
        )
    else:
        new_tag = new_tag.replace("<svg", f'<svg width="{width_value}"', 1)

    if re.search(r'height=["\']', new_tag, re.IGNORECASE):
        new_tag = re.sub(
            r'height=["\'][^"\']*["\']',
            f'height="{height_value}"',
            new_tag,
            count=1,
            flags=re.IGNORECASE,
        )
    else:
        new_tag = new_tag.replace("<svg", f'<svg height="{height_value}"', 1)

    svg_string = svg_string[: tag_match.start()] + new_tag + svg_string[tag_match.end() :]
    svg_string = flatten_svg_label_unicode(svg_string)
    return inject_svg_export_font(svg_string)


def _unicode_scripts_to_tspan(body: str) -> str:
    """Preserve meaning of Unicode super/subscripts in SVG labels (e.g. x², PO₂)."""
    out: list[str] = []
    for ch in body:
        if ch in "⁰¹²³⁴⁵⁶⁷⁸⁹":
            digit = ch.translate(_UNICODE_SUPERSCRIPT)
            out.append(
                f'<tspan baseline-shift="super" font-size="70%">{digit}</tspan>'
            )
        elif ch in "₀₁₂₃₄₅₆₇₈₉":
            digit = ch.translate(_UNICODE_SUBSCRIPT)
            out.append(
                f'<tspan baseline-shift="sub" font-size="70%">{digit}</tspan>'
            )
        else:
            out.append(ch)
    return "".join(out)


_CARET_PAREN_SUPERSCRIPT_RE = re.compile(r"\^\(([^)]+)\)")
_CARET_SUPERSCRIPT_RE = re.compile(r"\^([0-9a-zA-Z+\-/]+)")


def _caret_notation_to_tspan(body: str) -> str:
    """Convert ASCII caret exponents (e.g. 2^x, ^(1/x)) to SVG superscript tspans for PNG export."""

    def to_super(script: str) -> str:
        return f'<tspan baseline-shift="super" font-size="70%">{script}</tspan>'

    body = _CARET_PAREN_SUPERSCRIPT_RE.sub(lambda m: to_super(m.group(1)), body)
    return _CARET_SUPERSCRIPT_RE.sub(lambda m: to_super(m.group(1)), body)


# Combining marks the export font cannot draw (tofu □). Replace for PNG only.
_EXPORT_MISSING_MATH_MARKS = {
    "\u20d7": "\u2192",  # ⃗ → →  (vector B)
    "\u20d6": "\u2190",  # ⃖ → ←
    "\u20e1": "\u2194",  # ⃡ → ↔
    "\u20d1": "\u21c0",  # ⃑ → ⇀
    "\u20d0": "\u21bc",  # ⃐ → ↼
}


def flatten_export_missing_math_marks(svg_string: str) -> str:
    """Turn combining vector arrows into BMP arrows Noto can paint."""
    text = svg_string.replace("&#8407;", "\u20d7").replace("&#x20d7;", "\u20d7")
    text = text.replace("&#8406;", "\u20d6").replace("&#x20d6;", "\u20d6")
    for src, dest in _EXPORT_MISSING_MATH_MARKS.items():
        text = text.replace(src, dest)
    return text


def flatten_svg_label_unicode(svg_string: str) -> str:
    """Normalize Unicode and caret-notation scripts in SVG text for PNG export."""
    svg_string = flatten_export_missing_math_marks(svg_string)

    def normalize_text_node(match):
        open_tag, body, close_tag = match.group(1), match.group(2), match.group(3)
        if "<tspan" in body.lower():
            return match.group(0)
        new_body = body
        if any(ch in "⁰¹²³⁴⁵⁶⁷⁸⁹₀₁₂₃₄₅₆₇₈₉" for ch in body):
            new_body = _unicode_scripts_to_tspan(new_body)
        if "^" in new_body:
            new_body = _caret_notation_to_tspan(new_body)
        if new_body == body:
            return match.group(0)
        return f"{open_tag}{new_body}{close_tag}"

    return re.sub(
        r"(<(?:text|tspan)\b[^>]*>)([^<]*)(</(?:text|tspan)>)",
        normalize_text_node,
        svg_string,
        flags=re.IGNORECASE,
    )


def split_svg_blocks(content):
    pattern = re.compile(r"<svg[\s\S]*?</svg>", re.IGNORECASE)
    segments = []
    last_index = 0
    for match in pattern.finditer(content):
        if match.start() > last_index:
            segments.append(("text", content[last_index:match.start()]))
        segments.append(("svg", match.group(0)))
        last_index = match.end()
    if last_index < len(content):
        segments.append(("text", content[last_index:]))
    return segments


EXPORT_PAGE_WIDTH = 760
EXPORT_PAGE_MAX_HEIGHT = 12000
EXPORT_PNG_SCALE = 2.0
COMBINED_PAGE_WIDTH = EXPORT_PAGE_WIDTH
COMBINED_GAP = 20
COMBINED_MARGIN = 16

COLUMN_CONTENT_CSS = f"""
{_EXPORT_FONT_FACE_CSS}
.svg-text {{
  font-family: {_EXPORT_FONT_FAMILY};
  font-size: 0.95rem;
  line-height: 1.5;
  margin: 6px 0;
}}
.svg-text h3 {{
  font-size: 1.05rem;
  font-weight: 600;
  margin: 1rem 0 0.5rem;
}}
.svg-text h4 {{
  font-size: 1rem;
  font-weight: 600;
  margin: 0.85rem 0 0.4rem;
}}
.svg-text p {{
  margin: 0.5rem 0;
}}
.svg-text ul, .svg-text ol {{
  margin: 0.5rem 0 0.5rem 1.25rem;
}}
.svg-text blockquote {{
  border-left: 4px solid #d1d5db;
  margin: 0.75rem 0;
  padding: 0.5rem 0.9rem;
  background: #f9fafb;
}}
.svg-text hr {{
  border: none;
  border-top: 1px solid #e5e7eb;
  margin: 1rem 0;
}}
.svg-text strong {{
  font-weight: 600;
}}
.svg-wrap svg {{
  max-width: 100%;
  height: auto;
  display: block;
  margin: 8px 0;
}}
.svg-block svg text,
.svg-block svg tspan {{
  font-family: {_EXPORT_FONT_FAMILY} !important;
}}
.svg-block img {{
  max-width: 100%;
  height: auto;
  display: block;
  margin: 8px 0;
}}
.question-image {{
  margin: 0 0 16px;
  text-align: center;
}}
.question-image img {{
  max-width: 100%;
  height: auto;
  display: inline-block;
}}
.combined-section-header {{
  font-family: {_EXPORT_FONT_FAMILY};
  font-size: 1.25rem;
  font-weight: 700;
  margin: 0 0 12px;
  padding-bottom: 6px;
  border-bottom: 2px solid #e5e7eb;
  color: #111827;
}}
.combined-answer-section {{
  margin-top: 24px;
}}
mjx-container {{
  display: inline-block !important;
  width: auto !important;
  max-width: 100%;
  margin: 0 0.05em;
  vertical-align: middle;
}}
mjx-container[display="true"] {{
  display: block !important;
  width: auto !important;
  margin: 0.5em auto;
  text-align: center;
}}
mjx-container > svg {{
  max-width: none;
}}
.math-display {{
  margin: 0.6rem 0;
  overflow-x: auto;
}}
"""


MATH_PLACEHOLDER = "MATHJAXPH{index}MATHJAXPH"
DISPLAY_MATH_PATTERN = re.compile(r"\\\[[\s\S]*?\\\]|\$\$[\s\S]*?\$\$")
INLINE_MATH_PATTERN = re.compile(
    r"\\\([\s\S]*?\\\)|(?<!\$)\$(?!\$)[\s\S]*?(?<!\$)\$(?!\$)"
)

MATHJAX_HEAD_SCRIPTS = """
<script>
  window.MathJax = {
    tex: {
      inlineMath: [['$', '$'], ['\\\\(', '\\\\)']],
      displayMath: [['\\\\[', '\\\\]']]
    },
    svg: {
      fontCache: 'global'
    }
  };
</script>
<script async src="https://cdn.jsdelivr.net/npm/mathjax@3/es5/tex-svg.js"></script>
"""


def build_combined_section_header_html(title):
    return f'<h2 class="combined-section-header">{html_module.escape(title)}</h2>'


def build_question_image_html(image_url):
    if not image_url or not str(image_url).strip():
        return ""
    url = html_module.escape(str(image_url).strip(), quote=True)
    return f'<div class="question-image"><img src="{url}" alt="Question" /></div>'



def build_combined_body_html(image_url, segments):
    parts = []
    if image_url and str(image_url).strip():
        parts.append('<div class="combined-question-section">')
        parts.append(build_combined_section_header_html("Question"))
        parts.append(build_question_image_html(image_url))
        parts.append("</div>")

    if segments:
        parts.append('<div class="combined-answer-section">')
        parts.append(build_combined_section_header_html("Answer"))
        parts.append(build_column_body_html(segments))
        parts.append("</div>")

    return "\n".join(parts)


def build_combined_view_html(image_url, segments):
    return f"""<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <style>
    html, body {{
      margin: 0;
      padding: 0;
      background: #ffffff;
    }}
    .svg-wrap {{
      box-sizing: border-box;
      width: {EXPORT_PAGE_WIDTH}px;
      padding: 12px;
    }}
    {COLUMN_CONTENT_CSS}
  </style>
  {MATHJAX_HEAD_SCRIPTS}
</head>
<body>
  <div class="svg-wrap">
    {build_combined_body_html(image_url, segments)}
  </div>
</body>
</html>"""


def build_column_view_html(segments, bordered=False):
    if bordered:
        border_css = (
            "border: 1px solid #e5e7eb; border-radius: 6px; padding: 6px;"
        )
    else:
        border_css = "padding: 12px;"
    return f"""<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <style>
    html, body {{
      margin: 0;
      padding: 0;
      background: #ffffff;
    }}
    .svg-wrap {{
      box-sizing: border-box;
      width: {EXPORT_PAGE_WIDTH}px;
      {border_css}
    }}
    {COLUMN_CONTENT_CSS}
  </style>
  {MATHJAX_HEAD_SCRIPTS}
</head>
<body>
  <div class="svg-wrap">
    {build_column_body_html(segments)}
  </div>
</body>
</html>"""


def prepare_svg_segments(svg_code):
    cleaned = strip_code_fence(svg_code)
    if not cleaned:
        return None, "empty"
    if cleaned.startswith("NO_SVG_NEEDED"):
        return None, "no_svg_needed"
    if cleaned.startswith("ERROR"):
        return None, "error"
    segments = split_svg_blocks(cleaned)
    if not any(kind == "svg" for kind, _ in segments):
        segments = [("text", cleaned)]
    normalized = []
    for kind, content in segments:
        if kind == "text":
            content = normalize_text_math(content)
        normalized.append((kind, content))
    return normalized, "ok"


def normalize_segments_for_export(segments):
    normalized = []
    for kind, content in segments:
        if kind == "svg":
            normalized.append((kind, normalize_svg_for_export(content)))
        else:
            normalized.append((kind, content))
    return normalized


def build_column_body_html(segments):
    return build_svg_html(segments)


def build_column_export_html(segments):
    return f"""<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <style>
    body {{
      margin: 0;
      padding: 0;
      background: #ffffff;
    }}
    .svg-wrap {{
      padding: 12px;
      box-sizing: border-box;
    }}
    {COLUMN_CONTENT_CSS}
  </style>
</head>
<body>
  <div class="svg-wrap">
    {build_column_body_html(segments)}
  </div>
</body>
</html>"""


def measure_page_content_bottom(page, padding=24):
    bottom = padding
    for block in page.get_text("dict").get("blocks", []):
        bottom = max(bottom, block["bbox"][3] + padding)
    for drawing in page.get_drawings():
        bottom = max(bottom, drawing["rect"].y1 + padding)
    return bottom


def html_to_plaintext(html_fragment):
    text = re.sub(r"<br\s*/?>", "\n", html_fragment, flags=re.IGNORECASE)
    text = re.sub(r"</p>", "\n\n", text, flags=re.IGNORECASE)
    text = re.sub(r"</h3>", "\n\n", text, flags=re.IGNORECASE)
    text = re.sub(r"</blockquote>", "\n\n", text, flags=re.IGNORECASE)
    text = re.sub(
        r"<sub>([0-9]+)</sub>",
        lambda match: match.group(1).translate(
            str.maketrans("0123456789", "₀₁₂₃₄₅₆₇₈₉")
        ),
        text,
        flags=re.IGNORECASE,
    )
    text = re.sub(
        r"<sup>([0-9]+)</sup>",
        lambda match: match.group(1).translate(
            str.maketrans("0123456789", "⁰¹²³⁴⁵⁶⁷⁸⁹")
        ),
        text,
        flags=re.IGNORECASE,
    )
    text = re.sub(r"<[^>]+>", "", text)
    text = html_module.unescape(text)
    return re.sub(r"\n{3,}", "\n\n", text).strip()


def html_to_styled_blocks(html_fragment):
    blocks = []
    for part in re.split(
        r"(?=<h3\b|<p\b|<ul\b|<ol\b|<blockquote\b|<hr\b)",
        html_fragment,
        flags=re.IGNORECASE,
    ):
        part = part.strip()
        if not part:
            continue
        if re.match(r"<h3\b", part, re.IGNORECASE):
            text = html_module.unescape(re.sub(r"<[^>]+>", "", part)).strip()
            if text:
                blocks.append(
                    {"text": text, "fontsize": 13, "fontname": "hebo", "gap_after": 6}
                )
            continue
        if re.match(r"<h4\b", part, re.IGNORECASE):
            text = html_module.unescape(re.sub(r"<[^>]+>", "", part)).strip()
            if text:
                blocks.append(
                    {"text": text, "fontsize": 12, "fontname": "hebo", "gap_after": 5}
                )
            continue
        if re.match(r"<hr\b", part, re.IGNORECASE):
            blocks.append({"kind": "hr", "gap_after": 10})
            continue
        text = html_to_plaintext(part)
        if text:
            blocks.append(
                {"text": text, "fontsize": 11, "fontname": "helv", "gap_after": 8}
            )
    return blocks


MATH_RENDER_DPI = 72.0


def png_dimensions(png_bytes):
    return struct.unpack(">II", png_bytes[16:24])


MATH_DELIMITER_PATTERNS = (
    (re.compile(r"\\\[[\s\S]*?\\\]"), True),
    (re.compile(r"\$\$[\s\S]*?\$\$"), True),
    (re.compile(r"\\\([\s\S]*?\\\)"), False),
    (re.compile(r"(?<!\$)\$(?!\$)[\s\S]*?(?<!\$)\$(?!\$)"), False),
)


def split_math_segments(text):
    segments = []
    position = 0
    while position < len(text):
        earliest = None
        for pattern, is_display in MATH_DELIMITER_PATTERNS:
            match = pattern.search(text, position)
            if match and (earliest is None or match.start() < earliest[0].start()):
                earliest = (match, is_display)
        if earliest is None:
            remainder = text[position:]
            if remainder:
                segments.append(("text", remainder, False))
            break
        match, is_display = earliest
        if match.start() > position:
            segments.append(("text", text[position:match.start()], False))
        latex_body = match.group(0)
        if latex_body.startswith(r"\["):
            latex_body = latex_body[2:-2]
        elif latex_body.startswith("$$"):
            latex_body = latex_body[2:-2]
        elif latex_body.startswith(r"\("):
            latex_body = latex_body[2:-2]
        elif latex_body.startswith("$"):
            latex_body = latex_body[1:-1]
        segments.append(("math", latex_body.strip(), is_display))
        position = match.end()
    return segments


def normalize_latex_for_mathtext(latex):
    latex = latex.strip()
    latex = latex.replace(r"\implies", r"\Rightarrow")
    latex = latex.replace(r"\iff", r"\Leftrightarrow")
    latex = re.sub(r"\\text\{([^}]*)\}", r"\\mathrm{\1}", latex)
    latex = re.sub(r"\\left\s*", "", latex)
    latex = re.sub(r"\\right\s*", "", latex)
    return latex


def latex_to_png_bytes(latex, display=True):
    if math_needs_text_fallback(latex):
        raise ValueError("LaTeX contains non-ASCII text; render as Unicode text instead")

    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.figure import Figure

    latex = normalize_latex_for_mathtext(latex)
    fontsize = 11 if display else 10
    figure = Figure(dpi=MATH_RENDER_DPI)
    FigureCanvasAgg(figure)
    figure.patch.set_facecolor("white")
    try:
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", message=".*does not have a glyph.*")
            text = figure.text(0, 0, f"${latex}$", fontsize=fontsize)
            figure.canvas.draw()
        bbox = text.get_window_extent(renderer=figure.canvas.get_renderer()).expanded(
            1.08, 1.2
        )
        width_inches = max(bbox.width / figure.dpi, 0.01)
        height_inches = max(bbox.height / figure.dpi, 0.01)
        figure.set_size_inches(width_inches, height_inches)
        text.set_position(
            (
                -bbox.x0 / figure.dpi / width_inches,
                -bbox.y0 / figure.dpi / height_inches,
            )
        )
        buffer = io.BytesIO()
        figure.savefig(
            buffer,
            format="png",
            dpi=MATH_RENDER_DPI,
            facecolor="white",
            edgecolor="none",
        )
        return buffer.getvalue()
    finally:
        figure.clear()


def insert_hr_on_page(page, y, margin, page_width, gap):
    line_y = y + 8
    shape = page.new_shape()
    shape.draw_line(
        fitz.Point(margin, line_y),
        fitz.Point(page_width - margin, line_y),
    )
    shape.finish(color=(0.82, 0.84, 0.86), width=0.75)
    shape.commit()
    return line_y + gap


def insert_text_block_on_page(
    page,
    y,
    plain_text,
    margin,
    page_width,
    layout_height,
    gap,
    fontsize=11,
    fontname="helv",
):
    if not plain_text.strip():
        return y
    if text_needs_unicode_font(plain_text):
        unicode_font = ensure_unicode_font(page)
        if unicode_font:
            # hebo/helv lack subscripts (PO₂) and Greek (Δ⁹); always prefer embedded Unicode.
            fontname = unicode_font
    text_rect = fitz.Rect(margin, y, page_width - margin, layout_height - margin)
    overflow = page.insert_textbox(
        text_rect,
        plain_text,
        fontsize=fontsize,
        fontname=fontname,
        align=0,
    )
    if overflow < 0:
        raise ValueError("SVG column text exceeds export page height")
    used_height = (layout_height - margin) - y - overflow
    return y + max(used_height, fontsize + 6) + gap


def math_png_size_points(png_bytes):
    image_width, image_height = png_dimensions(png_bytes)
    width_points = image_width * 72.0 / MATH_RENDER_DPI
    height_points = image_height * 72.0 / MATH_RENDER_DPI
    return width_points, height_points


def insert_image_block_on_page(
    page, y, png_bytes, margin, content_width, display, gap
):
    image_width, image_height = math_png_size_points(png_bytes)
    scale = 1.0
    if image_width > content_width:
        scale = content_width / image_width
    draw_width = image_width * scale
    draw_height = image_height * scale
    x_offset = margin
    if display:
        x_offset = margin + (content_width - draw_width) / 2
    page.insert_image(
        fitz.Rect(x_offset, y, x_offset + draw_width, y + draw_height),
        stream=png_bytes,
    )
    return y + draw_height + gap


def layout_text_content_on_page(
    page, y, text_content, margin, page_width, content_width, layout_height, gap
):
    for kind, content, is_display in split_math_segments(text_content):
        if kind == "text":
            if not content.strip():
                continue
            html_fragment = render_markdown_text(content)
            for block in html_to_styled_blocks(html_fragment):
                if block.get("kind") == "hr":
                    y = insert_hr_on_page(
                        page, y, margin, page_width, block["gap_after"]
                    )
                    continue
                y = insert_text_block_on_page(
                    page,
                    y,
                    block["text"],
                    margin,
                    page_width,
                    layout_height,
                    block["gap_after"],
                    fontsize=block["fontsize"],
                    fontname=block["fontname"],
                )
        else:
            if math_needs_text_fallback(content):
                y = insert_text_block_on_page(
                    page, y, content, margin, page_width, layout_height, gap
                )
                continue
            try:
                png_bytes = latex_to_png_bytes(content, display=is_display)
            except Exception:
                fallback = content if text_needs_unicode_font(content) else (
                    f"\\[{content}\\]" if is_display else f"\\({content}\\)"
                )
                y = insert_text_block_on_page(
                    page, y, fallback, margin, page_width, layout_height, gap
                )
                continue
            math_gap = 6 if is_display else 4
            y = insert_image_block_on_page(
                page,
                y,
                png_bytes,
                margin,
                content_width,
                is_display,
                math_gap,
            )
    return y


def export_column_png_bytes_stacked(segments):
    """Fallback uses the same Playwright HTML path as Streamlit (avoid Cairo SVG rasterization)."""
    return export_column_png_bytes_playwright(segments)


def export_column_png_bytes_htmlbox(segments):
    segments = normalize_segments_for_export(segments)
    html_content = build_column_export_html(segments)
    document = fitz.open()
    page = document.new_page(width=EXPORT_PAGE_WIDTH, height=EXPORT_PAGE_MAX_HEIGHT)
    content_rect = fitz.Rect(16, 16, EXPORT_PAGE_WIDTH - 16, EXPORT_PAGE_MAX_HEIGHT - 16)
    page.insert_htmlbox(content_rect, html_content)
    content_bottom = measure_page_content_bottom(page)
    pixmap = page.get_pixmap(
        matrix=fitz.Matrix(EXPORT_PNG_SCALE, EXPORT_PNG_SCALE),
        clip=fitz.Rect(0, 0, EXPORT_PAGE_WIDTH, content_bottom),
        alpha=False,
    )
    png_bytes = pixmap.tobytes("png")
    document.close()
    return png_bytes


def playwright_event_loop_running() -> bool:
    """True when an asyncio loop is running (Jupyter, Cursor agent shell, async poll wrappers)."""
    try:
        import asyncio

        asyncio.get_running_loop()
        return True
    except RuntimeError:
        pass
    try:
        import asyncio

        loop = asyncio.get_event_loop()
        return bool(loop.is_running())
    except RuntimeError:
        return False


def prepare_playwright_for_materialize() -> None:
    """Use real Chromium install, not a missing Cursor sandbox browser cache."""
    import os

    raw = os.environ.get("PLAYWRIGHT_BROWSERS_PATH", "").strip()
    if not raw:
        return
    low = raw.lower()
    if "cursor-sandbox" in low or "sandbox-cache" in low:
        os.environ.pop("PLAYWRIGHT_BROWSERS_PATH", None)
        print(
            "[materialize] unset PLAYWRIGHT_BROWSERS_PATH (was Cursor sandbox; using default browser install)",
            flush=True,
        )


def _run_sync_playwright_safe(fn):
    """Run Playwright sync API even when called from a Jupyter asyncio loop."""
    import concurrent.futures

    if not playwright_event_loop_running():
        return fn()

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
        return executor.submit(fn).result()


def _wait_for_svg_screenshot(page) -> None:
    """Diagram-only: no networkidle / MathJax / 300ms pad (those made materialize take hours)."""
    page.locator("svg").first.wait_for(state="visible", timeout=30000)
    try:
        page.wait_for_function(
            """async () => {
              if (!document.fonts) return true;
              await document.fonts.ready;
              return true;
            }""",
            timeout=4000,
        )
    except Exception:
        pass


def _wait_for_playwright_page_render(page) -> None:
    page.wait_for_load_state("networkidle", timeout=60000)
    page.wait_for_function(
        """async () => {
          if (!document.fonts) return true;
          await document.fonts.load('11px "Export Unicode"');
          await document.fonts.load('600 11px "Export Unicode"');
          await document.fonts.load('700 11px "Export Unicode"');
          await document.fonts.load('12px system-ui');
          await document.fonts.load('bold 16px system-ui');
          return document.fonts.status === 'loaded';
        }""",
        timeout=60000,
    )
    needs_math = page.evaluate(
        r"""() => {
          const html = document.body ? document.body.innerHTML : '';
          return /\\\[|\\\(|<span class=\"math/.test(html);
        }"""
    )
    if needs_math and page.evaluate("() => typeof MathJax !== 'undefined'"):
        page.evaluate(
            "() => MathJax.typesetPromise ? MathJax.typesetPromise() : Promise.resolve()"
        )
        page.wait_for_function(
            """() => {
              const nodes = document.querySelectorAll('mjx-container');
              return nodes.length === 0 || [...nodes].every((node) => node.querySelector('svg'));
            }""",
            timeout=60000,
        )
    page.wait_for_timeout(300)


def screenshot_html_wrap(html, page_width=EXPORT_PAGE_WIDTH):
    from playwright.sync_api import sync_playwright

    def _render() -> bytes:
        with tempfile.NamedTemporaryFile(
            "w", suffix=".html", delete=False, encoding="utf-8"
        ) as tmp:
            tmp.write(html)
            html_path = tmp.name

        try:
            with sync_playwright() as playwright:
                browser = playwright.chromium.launch(headless=True)
                page = browser.new_page(
                    viewport={"width": page_width, "height": 900},
                    device_scale_factor=EXPORT_PNG_SCALE,
                )
                page.goto(f"file://{html_path}", wait_until="load", timeout=60000)
                _wait_for_playwright_page_render(page)
                content_height = page.evaluate(
                    """() => {
                      const wrap = document.querySelector('.svg-wrap');
                      if (!wrap) return 900;
                      return Math.ceil(wrap.scrollHeight + 24);
                    }"""
                )
                page.set_viewport_size(
                    {"width": page_width, "height": max(int(content_height), 400)}
                )
                _wait_for_playwright_page_render(page)
                page.evaluate(
                    """() => {
                      document.documentElement.style.overflow = 'hidden';
                      document.body.style.overflow = 'hidden';
                    }"""
                )
                png_bytes = page.locator(".svg-wrap").screenshot(type="png")
                browser.close()
            return png_bytes
        finally:
            os.unlink(html_path)

    return _run_sync_playwright_safe(_render)


def export_column_png_bytes_playwright(segments):
    html = build_column_view_html(segments)
    return screenshot_html_wrap(html)


def protect_inline_math(text):
    placeholders = []

    def save(match):
        placeholders.append(match.group(0))
        return MATH_PLACEHOLDER.format(index=len(placeholders) - 1)

    return INLINE_MATH_PATTERN.sub(save, text), placeholders


def protect_math_delimiters(text):
    placeholders = []

    def save(match):
        placeholders.append(match.group(0))
        return MATH_PLACEHOLDER.format(index=len(placeholders) - 1)

    text = re.sub(r"\\\[[\s\S]*?\\\]", save, text)
    text = re.sub(r"\\\([\s\S]*?\\\)", save, text)
    text = re.sub(r"\$\$[\s\S]*?\$\$", save, text)
    text = re.sub(r"(?<!\$)\$(?!\$)[\s\S]*?(?<!\$)\$(?!\$)", save, text)
    return text, placeholders


def restore_math_delimiters(html_text, placeholders):
    for index, original in enumerate(placeholders):
        html_text = html_text.replace(MATH_PLACEHOLDER.format(index=index), original)
    return html_text


def normalize_display_math_block(math_block):
    math_block = math_block.strip()
    if math_block.startswith("$$") and math_block.endswith("$$"):
        return "\\[" + math_block[2:-2].strip() + "\\]"
    return math_block


EXISTING_MATH_PATTERN = re.compile(
    r"\\\[[\s\S]*?\\\]|\\\([\s\S]*?\\\)|\$\$[\s\S]*?\$\$|(?<!\$)\$(?!\$)[\s\S]*?(?<!\$)\$(?!\$)"
)
PAREN_WITH_LATEX_PATTERN = re.compile(r"\([^()]*\\[a-zA-Z]+[^()]*\)")
STANDALONE_LATEX_CMD_PATTERN = re.compile(
    r"\\(?:infty|alpha|beta|gamma|delta|sigma|pi|theta|lambda|cdot|times|pm|leq|geq|neq|approx|to|quad|ominus|mathbb|mathrm)(?:\{[^{}]*\})*"
)
_FRAC_CMD_PATTERN = re.compile(r"\\(?:d|t)?frac(?![a-zA-Z])")
_SQRT_CMD_PATTERN = re.compile(r"\\sqrt(?![a-zA-Z])")
_BARE_MATH_LINE_START = re.compile(r"^\\(?:frac|tfrac|dfrac|sqrt|Bigl|bigl|Big|big)")
_BARE_MATH_LINE_PROSE = re.compile(
    r"^(?:Thus|Therefore|Since|Hence|So|On |Then |A |We |The |Intersecting|Combining|Leads|Using|Divide|Hello|Great|Here|Student|Case|First|Next|Finally|Note|Also|Remember|Let)\b",
    re.IGNORECASE,
)


def _is_bare_math_line(stripped: str) -> bool:
    """Detect standalone LaTeX lines that should be wrapped as one math expression."""
    if not stripped or stripped.startswith("#") or stripped.startswith("**"):
        return False
    if stripped.startswith("> "):
        stripped = stripped[2:].strip()
    if EXISTING_MATH_PATTERN.fullmatch(stripped):
        return False
    if _BARE_MATH_LINE_PROSE.match(stripped):
        return False
    if re.match(r"^[A-Za-z]{4,}[!\s,:]", stripped):
        return False
    if _BARE_MATH_LINE_START.match(stripped):
        return True
    if "\\" not in stripped:
        return False
    if re.search(
        r"\\(?:frac|tfrac|dfrac|le|ge|implies|Longleftrightarrow|Leftrightarrow|neq)",
        stripped,
    ):
        return True
    if re.search(r"\\(?:in|cup|cap)\b", stripped) and not re.match(
        r"^[A-Z][a-z]{2,}\s", stripped
    ):
        return True
    return False


def _wrap_bare_math_line(line: str) -> str:
    stripped = line.strip()
    body = stripped[2:].strip() if stripped.startswith("> ") else stripped
    if not _is_bare_math_line(stripped):
        return line
    indent = line[: len(line) - len(line.lstrip())]
    prefix = "> " if stripped.startswith("> ") else ""
    return f"{indent}{prefix}\\({body}\\)"


def _process_text_chunk_for_latex(chunk: str) -> str:
    """Wrap bare math lines and remaining undelimited LaTeX in text segments."""
    lines = chunk.split("\n")
    processed: list[str] = []
    for line in lines:
        if _is_bare_math_line(line.strip()):
            processed.append(_wrap_bare_math_line(line))
            continue
        line = _wrap_displaystyle_expressions(line)
        line = _wrap_compound_latex_commands(line)
        line = PAREN_WITH_LATEX_PATTERN.sub(
            lambda match: rf"\({match.group(0)}\)", line
        )
        pieces = re.split(r"(\\\(.*?\\\))", line)
        wrapped: list[str] = []
        for piece in pieces:
            if piece.startswith(r"\(") and piece.endswith(r"\)"):
                wrapped.append(piece)
            else:
                wrapped.append(
                    STANDALONE_LATEX_CMD_PATTERN.sub(
                        lambda match: rf"\({match.group(0)}\)", piece
                    )
                )
        processed.append("".join(wrapped))
    return "\n".join(processed)
def normalize_shorthand_frac_commands(text: str) -> str:
    """Repair LLM shorthand like \\tfrac12 or \\tfrac\\pi6 missing braced arguments."""
    text = str(text)
    text = re.sub(r"\\sqrt(?!\{)([0-9]+)", r"\\sqrt{\1}", text)
    text = re.sub(
        r"\\(tfrac|dfrac|frac)(\\[a-zA-Z]+)(\d+)(?![0-9a-zA-Z{])",
        r"\\\1{\2}{\3}",
        text,
    )
    text = re.sub(
        r"\\(tfrac|dfrac|frac)(\d)(\d)(?!\d)",
        r"\\\1{\2}{\3}",
        text,
    )
    return text


def _skip_balanced(text: str, pos: int, open_ch: str, close_ch: str) -> int:
    if pos >= len(text) or text[pos] != open_ch:
        return pos
    depth = 0
    index = pos
    while index < len(text):
        char = text[index]
        if char == open_ch:
            depth += 1
        elif char == close_ch:
            depth -= 1
            if depth == 0:
                return index + 1
        index += 1
    return pos


def _wrap_compound_latex_commands(text: str) -> str:
    """Wrap \\frac{…}{…} and \\sqrt{…} including nested braces as single inline math."""
    output: list[str] = []
    index = 0
    length = len(text)
    while index < length:
        frac_match = _FRAC_CMD_PATTERN.match(text, index)
        if frac_match:
            end = frac_match.end()
            for _ in range(2):
                while end < length and text[end].isspace():
                    end += 1
                end = _skip_balanced(text, end, "{", "}")
            output.append(rf"\({text[index:end]}\)")
            index = end
            continue

        sqrt_match = _SQRT_CMD_PATTERN.match(text, index)
        if sqrt_match:
            end = sqrt_match.end()
            while end < length and text[end].isspace():
                end += 1
            if end < length and text[end] == "[":
                end = _skip_balanced(text, end, "[", "]")
            while end < length and text[end].isspace():
                end += 1
            end = _skip_balanced(text, end, "{", "}")
            output.append(rf"\({text[index:end]}\)")
            index = end
            continue

        output.append(text[index])
        index += 1
    return "".join(output)


def _wrap_displaystyle_expressions(text: str) -> str:
    """Wrap bare \\displaystyle … expressions as display math before inline wrapping."""
    marker = r"\displaystyle"
    output: list[str] = []
    index = 0
    while index < len(text):
        found = text.find(marker, index)
        if found == -1:
            output.append(text[index:])
            break
        output.append(text[index:found])
        cursor = found + len(marker)
        while cursor < len(text) and text[cursor].isspace():
            cursor += 1

        end = cursor
        frac_match = _FRAC_CMD_PATTERN.match(text, cursor)
        if frac_match:
            end = frac_match.end()
            for _ in range(2):
                while end < len(text) and text[end].isspace():
                    end += 1
                end = _skip_balanced(text, end, "{", "}")
        else:
            while end < len(text):
                if text[end] == "\n":
                    break
                if text[end : end + 2] == "**" and end > cursor:
                    break
                end += 1

        expr = text[cursor:end].strip()
        if expr:
            output.append(rf"\[{expr}\]")
        else:
            output.append(marker)
        index = end
    return "".join(output)


def _strip_displaystyle_in_inline_math(math_chunk: str) -> str:
    """Remove redundant \\displaystyle inside \\(...\\) delimiters."""
    if not (math_chunk.startswith(r"\(") and math_chunk.endswith(r"\)")):
        return math_chunk
    inner = re.sub(r"\\displaystyle\s*", "", math_chunk[2:-2])
    return rf"\({inner}\)"


def wrap_undelimited_latex(text):
    """Wrap bare LaTeX commands outside math delimiters in inline math."""
    parts = []
    last = 0
    for match in EXISTING_MATH_PATTERN.finditer(text):
        if match.start() > last:
            parts.append(("text", text[last : match.start()]))
        parts.append(("math", match.group(0)))
        last = match.end()
    if last < len(text):
        parts.append(("text", text[last:]))

    result = []
    for kind, chunk in parts:
        if kind == "math":
            result.append(_strip_displaystyle_in_inline_math(chunk))
            continue
        result.append(_process_text_chunk_for_latex(chunk))
    return "".join(result)


def dedent_spurious_codeblock_lines(text):
    """Unindent lines that markdown would treat as code blocks but are prose."""
    lines = []
    for line in text.split("\n"):
        match = re.match(r"^( {4,})(\S.*)$", line)
        if not match:
            lines.append(line)
            continue
        content = match.group(2)
        if (
            "**" in content
            or re.match(
                r"(?:Thus|Therefore|Since|Hence|So|For|We|The|This|Because|Note|Also|Similarly)\b",
                content,
            )
            or (content.endswith(".") and re.search(r"[a-z]{3,}", content))
        ):
            lines.append(content)
            continue
        lines.append(line)
    return "\n".join(lines)


def normalize_latex_for_mathjax(text):
    """MathJax math mode supports \\mathbf, not \\textbf."""
    text = re.sub(r"\\textbf\{([^}]*)\}", r"\\mathbf{\1}", str(text))

    def escape_text_body(match):
        body = match.group(1).replace("'", "\\'")
        return f"\\text{{{body}}}"

    return re.sub(r"\\text\{([^}]*)\}", escape_text_body, text)


def convert_text_only_display_math(text):
    """Biology solutions often end with a text-only \\[ ... \\] summary line."""
    pattern = re.compile(
        r"\\\[\s*\\text\{([^}]*)\}\s*=\s*\\(?:mathbf|textbf)\{([^}]*)\}\s*\\\]",
        re.DOTALL,
    )

    def repl(match):
        lhs = match.group(1).strip()
        rhs = match.group(2).strip()
        return f"\n\n**{lhs}** = **{rhs}**\n\n"

    return pattern.sub(repl, str(text))


def convert_unicode_subscripts_superscripts_to_html(text):
    """PO₂ / Δ⁹ in prose → HTML sub/sup so Playwright and PyMuPDF render reliably."""

    def sub_repl(match):
        digits = match.group(2).translate(_UNICODE_SUBSCRIPT)
        return f"{match.group(1)}<sub>{digits}</sub>"

    def sup_repl(match):
        digits = match.group(2).translate(_UNICODE_SUPERSCRIPT)
        return f"{match.group(1)}<sup>{digits}</sup>"

    text = re.sub(r"([A-Za-zΔα-ω])([₀₁₂₃₄₅₆₇₈₉]+)", sub_repl, str(text))
    text = re.sub(r"([A-Za-zΔα-ω])([⁰¹²³⁴⁵⁶⁷⁸⁹]+)", sup_repl, text)
    return text


def normalize_text_math(text):
    text = dedent_spurious_codeblock_lines(text)
    text = normalize_shorthand_frac_commands(text)
    text = convert_text_only_display_math(text)
    text = convert_unicode_subscripts_superscripts_to_html(text)
    text = wrap_undelimited_latex(text)
    text = convert_inline_display_math(text)
    return normalize_latex_for_mathjax(text)


def convert_inline_display_math(text):
    """Use \\(...\\) when \\[...\\] appears mid-sentence; keep standalone lines as display math."""
    lines = text.split("\n")
    output = []
    index = 0
    while index < len(lines):
        line = lines[index]
        if line.strip() == r"\[":
            block = [line]
            index += 1
            while index < len(lines) and lines[index].strip() != r"\]":
                block.append(lines[index])
                index += 1
            if index < len(lines):
                block.append(lines[index])
                index += 1
            output.extend(block)
            continue

        def inline_if_embedded(match):
            before = line[: match.start()].strip()
            after = line[match.end() :].strip()
            raw = match.group(0)
            if raw.startswith("\\[") and before in {"", ">"}:
                return raw
            if (before or after) and raw.startswith("\\["):
                return rf"\({raw[2:-2].strip()}\)"
            return raw

        output.append(DISPLAY_MATH_PATTERN.sub(inline_if_embedded, line))
        index += 1
    return "\n".join(output)


def unwrap_display_math_paragraphs(html_text):
    return re.sub(
        r"<p>\s*(\\\[.*?\\\])\s*</p>",
        r'<div class="math-display">\1</div>',
        html_text,
        flags=re.DOTALL,
    )


def render_markdown_text(text):
    text = normalize_text_math(text)
    parts = []
    last_index = 0
    for match in DISPLAY_MATH_PATTERN.finditer(text):
        if match.start() > last_index:
            parts.append(("text", text[last_index:match.start()]))
        parts.append(("display", match.group(0)))
        last_index = match.end()
    if last_index < len(text):
        parts.append(("text", text[last_index:]))

    rendered_parts = []
    for kind, chunk in parts:
        if kind == "display":
            rendered_parts.append(
                f'<div class="math-display">{normalize_display_math_block(normalize_latex_for_mathjax(chunk))}</div>'
            )
            continue
        if not chunk.strip():
            continue
        protected, placeholders = protect_inline_math(chunk)
        rendered = md.markdown(protected, extensions=["sane_lists"])
        rendered = restore_math_delimiters(rendered, placeholders)
        rendered = unwrap_display_math_paragraphs(rendered)
        rendered_parts.append(rendered)
    return "\n".join(rendered_parts)


def build_png_block_html(png_bytes):
    encoded = base64.standard_b64encode(png_bytes).decode("ascii")
    return (
        f'<div class="svg-block">'
        f'<img src="data:image/png;base64,{encoded}" alt="Diagram" />'
        f"</div>"
    )


def build_svg_html(segments):
    parts = []
    for kind, content in segments:
        if kind == "svg":
            parts.append(f'<div class="svg-block">{content}</div>')
            continue
        if kind == "png":
            parts.append(build_png_block_html(content))
            continue
        if isinstance(content, str) and not content.strip():
            continue
        parts.append(f'<div class="svg-text">{render_markdown_text(content)}</div>')
    return "\n".join(parts)


def extract_svg_strings(content):
    if not content or not str(content).strip():
        return []
    return [
        segment
        for kind, segment in split_svg_blocks(str(content))
        if kind == "svg"
    ]


def get_row_base_filename(row, row_number):
    parts = []
    if "subject" in row.index:
        subject = row.get("subject")
        if pd.notna(subject) and str(subject).strip():
            parts.append(re.sub(r"[^\w.-]+", "_", str(subject).strip().lower()))
    for col in ("filename", "question_number", "row_index", "message_id"):
        if col not in row.index:
            continue
        value = row.get(col)
        if pd.notna(value) and str(value).strip():
            parts.append(re.sub(r"[^\w.-]+", "_", str(value).strip()))
            break
    if parts:
        return "_".join(parts)
    return f"row_{row_number}"


def make_png_filename(row, row_number, svg_index, svg_count, suffix=""):
    base = get_row_base_filename(row, row_number)
    if suffix:
        if svg_count > 1:
            return f"{base}_{suffix}_{svg_index + 1}.png"
        return f"{base}_{suffix}.png"
    if svg_count > 1:
        return f"{base}_svg_{svg_index + 1}.png"
    return f"{base}.png"


def _playwright_chromium_launch(playwright):
    """One Chromium process. Reuse across SVGs; do not share across threads."""
    return playwright.chromium.launch(
        headless=True,
        args=["--disable-dev-shm-usage"],
    )


def _screenshot_svg_html_on_browser(browser, html: str, viewport_width: int, viewport_height: int, scale: float) -> bytes:
    with tempfile.NamedTemporaryFile("w", suffix=".html", delete=False, encoding="utf-8") as tmp:
        tmp.write(html)
        html_path = tmp.name
    page = None
    try:
        with _silence_mupdf_stderr():
            page = browser.new_page(
                viewport={"width": viewport_width, "height": viewport_height},
                device_scale_factor=scale,
            )
            console_lines: list[str] = []
            page.on("console", lambda msg: console_lines.append(str(msg.text)))
            page.on("pageerror", lambda err: console_lines.append(str(err)))
            try:
                page.goto(f"file://{html_path}", wait_until="domcontentloaded", timeout=30000)
                _wait_for_svg_screenshot(page)
                return page.locator("svg").first.screenshot(type="png")
            except Exception as exc:
                raise PlaywrightSvgRenderError(str(exc), console_lines) from exc
    finally:
        if page is not None:
            page.close()
        os.unlink(html_path)


def svg_to_png_bytes_playwright(svg_string, scale=2.0, *, browser=None):
    """Render one SVG via headless Chromium — matches Streamlit browser fidelity.

    Pass a live `browser` from materialize workers so Chromium is launched once
    per worker, not once per SVG.
    """
    from playwright.sync_api import sync_playwright

    normalized_svg = normalize_svg_for_export(svg_string)
    width, height = extract_svg_dimensions(normalized_svg)
    css_width = int(width or 600)
    css_height = int(height or 400)
    viewport_width = int(css_width + 32)
    viewport_height = int(css_height + 32)
    html = f"""<!DOCTYPE html>
<html><head><meta charset="utf-8"><style>
{_EXPORT_FONT_FACE_CSS}
html, body {{
  margin: 0;
  padding: 8px;
  background: #fff;
  font-family: {_EXPORT_FONT_FAMILY};
}}
.svg-block svg {{
  display: block;
  width: {css_width}px;
  height: {css_height}px;
  max-width: none;
}}
{COLUMN_CONTENT_CSS}
</style></head><body><div class="svg-wrap"><div class="svg-block">{normalized_svg}</div></div></body></html>"""

    if browser is not None:
        return _screenshot_svg_html_on_browser(browser, html, viewport_width, viewport_height, scale)

    def _render() -> bytes:
        with sync_playwright() as playwright:
            launched = _playwright_chromium_launch(playwright)
            try:
                return _screenshot_svg_html_on_browser(
                    launched, html, viewport_width, viewport_height, scale
                )
            finally:
                launched.close()

    return _run_sync_playwright_safe(_render)


def svg_to_png_bytes_cairosvg(svg_string, scale=2.0):
    import cairosvg

    normalized_svg = normalize_svg_for_export(svg_string)
    width, _height = extract_svg_dimensions(normalized_svg)
    output_width = int((width or 600) * scale)
    with _silence_mupdf_stderr():
        return cairosvg.svg2png(
            bytestring=normalized_svg.encode("utf-8"),
            output_width=output_width,
        )


def svg_to_png_bytes_fitz(svg_string, scale=2.0):
    normalized_svg = harden_svg_for_mupdf(normalize_svg_for_export(svg_string))
    width, height = extract_svg_dimensions(normalized_svg)
    max_edge = 4096
    if width and height:
        largest = max(width, height) * scale
        if largest > max_edge:
            scale = max_edge / max(width, height)
    with _silence_mupdf_stderr():
        document = fitz.open(stream=normalized_svg.encode("utf-8"), filetype="svg")
        try:
            page = document[0]
            page_rect = page.rect
            if page_rect.width <= 0 or page_rect.height <= 0:
                raise ValueError("SVG rendered with zero dimensions")
            pixmap = page.get_pixmap(matrix=fitz.Matrix(scale, scale), alpha=False)
            if pixmap.width <= 0 or pixmap.height <= 0:
                raise ValueError("PNG export produced zero dimensions")
            return pixmap.tobytes("png")
        finally:
            document.close()


def svg_to_png_bytes(svg_string, scale=2.0):
    """Playwright PNG that passes sanity. Fitz only if Chromium cannot start."""
    return render_svg_png_judge_pixels(svg_string, scale, padding=None)


def export_column_png_bytes(segments):
    segments = normalize_segments_for_export(segments)
    for exporter in (
        export_column_png_bytes_playwright,
        export_column_png_bytes_stacked,
        export_column_png_bytes_htmlbox,
    ):
        try:
            return exporter(segments)
        except Exception:
            continue
    raise ValueError("No exportable content in SVG column")



def svg_code_to_column_png_bytes(svg_code) -> bytes:
    """Render full svg_code answer text + embedded diagram(s) to one PNG."""
    segments, status = prepare_svg_segments(svg_code)
    if status != "ok" or not segments:
        raise ValueError(f"No exportable content in svg_code (status={status!r})")
    return export_column_png_bytes(segments)


DIAGRAM_PLACEHOLDER = "<Diagram_1>"


def pcm_diagram_placeholder(index: int) -> str:
    return f"<Diagram_{index}>"


# Matches <Diagram_N>, <diagram_n> (placement prompt), and legacy biology tokens.
DIAGRAM_PLACEHOLDER_RE = re.compile(
    r"(?:"
    r"<\s*Diagram_\d+\s*>"
    r"|<\s*diagram_\d+\s*>"
    r"|<\s*(?:BIO_)?DIAGRAM_IMAGE(?:_\d+)?\s*>"
    r"|\{\{\s*(?:BIO_)?DIAGRAM_IMAGE(?:_\d+)?\s*\}\}"
    r")",
    re.IGNORECASE,
)

# Backward-compatible aliases
BIO_DIAGRAM_PLACEHOLDER = DIAGRAM_PLACEHOLDER
BIO_DIAGRAM_PLACEHOLDER_RE = DIAGRAM_PLACEHOLDER_RE


def strip_diagram_placeholders(text: str) -> str:
    cleaned = DIAGRAM_PLACEHOLDER_RE.sub("", str(text))
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


strip_bio_diagram_placeholders = strip_diagram_placeholders


def canonical_diagram_placeholder_token(index: int = 1) -> str:
    """Placement / LMM expect lowercase ``<diagram_n>``."""
    return f"<diagram_{int(index)}>"


def _placeholder_index_from_match(match: re.Match[str]) -> int:
    nums = re.findall(r"\d+", match.group(0))
    return int(nums[0]) if nums else 1


def normalize_diagram_placeholders(text: str) -> str:
    """Collapse whitespace/newlines inside placeholder tokens to canonical ``<diagram_n>``."""

    def repl(match: re.Match[str]) -> str:
        return canonical_diagram_placeholder_token(_placeholder_index_from_match(match))

    return DIAGRAM_PLACEHOLDER_RE.sub(repl, str(text or ""))


def diagram_placeholder_issues(
    text: str,
    *,
    expected_count: int | None = None,
) -> list[str]:
    """
    Return human-readable issues for placement/LMM validation.

    ``expected_count`` None skips count check; 0 means diagram-no prose.
    """
    raw = str(text or "")
    if not raw.strip():
        if expected_count and expected_count > 0:
            return ["missing_placeholder_empty_solution"]
        return []

    issues: list[str] = []
    matches = list(DIAGRAM_PLACEHOLDER_RE.finditer(raw))
    if expected_count is not None and expected_count > 0 and not matches:
        issues.append("missing_diagram_placeholder")
    for match in matches:
        token = match.group(0)
        canon = canonical_diagram_placeholder_token(_placeholder_index_from_match(match))
        if token != canon:
            issues.append(f"malformed_placeholder:{token!r}")
    if expected_count is not None and expected_count > 0 and len(matches) != expected_count:
        issues.append(f"placeholder_count_{len(matches)}_expected_{expected_count}")
    return issues


def prepare_bio_segments(solution_with_image, diagram_png_path):
    """Split biology solution text on the first diagram placeholder; inject one PNG."""
    path = Path(diagram_png_path) if not isinstance(diagram_png_path, Path) else diagram_png_path
    if not path.is_file():
        raise FileNotFoundError(f"Diagram PNG not found: {path}")

    png_bytes = path.read_bytes()
    text = "" if solution_with_image is None or pd.isna(solution_with_image) else str(solution_with_image).strip()
    matches = list(DIAGRAM_PLACEHOLDER_RE.finditer(text))
    if matches:
        anchor = matches[0]
        before = strip_diagram_placeholders(text[: anchor.start()])
        after = strip_diagram_placeholders(text[anchor.end() :])
    else:
        before, after = text, ""

    segments = []
    if before.strip():
        segments.append(("text", before))
    segments.append(("png", png_bytes))
    if after.strip():
        segments.append(("text", after))
    if not segments:
        raise ValueError("No exportable biology solution content")
    return segments


def render_bio_solution_png(solution_with_image, diagram_png_path) -> bytes:
    """Render solution_with_image + gpt-image diagram to one stacked PNG."""
    segments = prepare_bio_segments(solution_with_image, diagram_png_path)
    return export_column_png_bytes(segments)


def pcm_embedded_svg_count(svg_code) -> int:
    """Count extractable <svg> blocks after conservative Vertex merge repair."""
    return len(split_pcm_svg_code_for_judge(svg_code)[1])


def split_pcm_svg_code_for_judge(svg_code) -> tuple[str, list[str]]:
    """Replace each embedded SVG with <Diagram_N>; return prose + svg strings in order."""
    cleaned = prepare_pcm_svg_code_for_parse(svg_code)
    if not cleaned:
        return "", []
    lower = cleaned.lower()
    if lower.startswith("no image needed") or cleaned.upper().startswith("ERROR"):
        return cleaned, []

    segments = split_svg_blocks(cleaned)
    text_parts: list[str] = []
    svg_strings: list[str] = []
    diagram_index = 0

    for kind, content in segments:
        if kind == "svg":
            diagram_index += 1
            text_parts.append(pcm_diagram_placeholder(diagram_index))
            svg_strings.append(content)
        else:
            text_parts.append(content)

    if not svg_strings and segments:
        return cleaned, []
    return "".join(text_parts).strip(), svg_strings


def render_diagram_pngs_from_svgs(svg_strings: list[str]) -> list[bytes]:
    return [svg_to_png_bytes(svg_string) for svg_string in svg_strings]


def load_diagram_png_file(path) -> bytes:
    diagram_path = Path(path)
    if not diagram_path.is_file():
        raise FileNotFoundError(f"Diagram PNG not found: {diagram_path}")
    return diagram_path.read_bytes()


def pcm_diagram_png_filename(row_index: int, diagram_index: int, stem: str | None = None) -> str:
    prefix = (stem or "").strip() or f"row_{int(row_index):04d}"
    return f"{prefix}_diagram_{int(diagram_index)}.png"


def pcm_diagram_png_matches_row(
    path_str: str,
    row_index: int,
    diagram_index: int | None = None,
) -> bool:
    """True when path basename matches this pipeline row's diagram file naming."""
    path = Path(str(path_str or "").strip())
    if diagram_index is not None:
        return path.name == pcm_diagram_png_filename(row_index, diagram_index)
    return bool(
        re.match(
            rf"row_{int(row_index):04d}_diagram_\d+\.png$",
            path.name,
            re.IGNORECASE,
        )
    )


def pcm_diagram_paths_match_row(paths: list[str], row_index: int) -> bool:
    if not paths:
        return False
    for diagram_index, path_str in enumerate(paths, start=1):
        if not pcm_diagram_png_matches_row(path_str, row_index, diagram_index):
            return False
    return True


def newest_path_mtime(paths: list[str]) -> float:
    mtimes = [Path(path).stat().st_mtime for path in paths if Path(path).is_file()]
    return max(mtimes) if mtimes else 0.0


def solution_png_is_stale(solution_path, diagram_paths: list[str]) -> bool:
    """True when diagram PNG(s) are newer than an exported solution composite."""
    solution = Path(solution_path)
    if not solution.is_file():
        return True
    if not diagram_paths or not all(Path(path).is_file() for path in diagram_paths):
        return False
    return newest_path_mtime(diagram_paths) > solution.stat().st_mtime


def materialize_pcm_diagram_pngs(
    svg_code,
    out_dir,
    row_index: int,
    *,
    skip_existing: bool = True,
) -> list[str]:
    """Render each embedded SVG in svg_code to its own PNG file."""
    _, svg_strings = split_pcm_svg_code_for_judge(svg_code)
    if not svg_strings:
        return []

    output_dir = Path(out_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    saved_paths: list[str] = []

    for diagram_index, svg_string in enumerate(svg_strings, start=1):
        out_path = output_dir / pcm_diagram_png_filename(row_index, diagram_index)
        if skip_existing and out_path.is_file():
            saved_paths.append(str(out_path.resolve()))
            continue
        out_path.write_bytes(svg_to_png_bytes(svg_string))
        saved_paths.append(str(out_path.resolve()))

    return saved_paths


def materialize_pcm_diagram_pngs_padded(
    svg_code,
    out_dir,
    row_index: int,
    *,
    skip_existing: bool = True,
    padding: float | None = 16.0,
    scale: float = 2.0,
    file_stem: str | None = None,
    browser=None,
) -> list[str]:
    """Render each embedded SVG to PNG. Default 16px viewBox expand for labels."""
    _, svg_strings = split_pcm_svg_code_for_judge(svg_code)
    if not svg_strings:
        return []

    output_dir = Path(out_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    saved_paths: list[str] = []

    for diagram_index, svg_string in enumerate(svg_strings, start=1):
        out_path = output_dir / pcm_diagram_png_filename(row_index, diagram_index, stem=file_stem)
        if skip_existing and out_path.is_file():
            saved_paths.append(str(out_path.resolve()))
            continue
        out_path.write_bytes(
            svg_to_png_bytes_padded(svg_string, scale=scale, padding=padding, browser=browser)
        )
        saved_paths.append(str(out_path.resolve()))

    return saved_paths


def load_pcm_diagram_png_paths(stored_value) -> list[str]:
    """Parse pcm_diagram_paths column (JSON list or single path)."""
    if stored_value is None or (isinstance(stored_value, float) and pd.isna(stored_value)):
        return []
    text = str(stored_value).strip()
    if not text or text.lower() == "nan":
        return []
    if text.startswith("["):
        import json

        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            return []
        if isinstance(payload, list):
            return [str(path).strip() for path in payload if str(path).strip()]
        return []
    return [text]


def backup_pcm_diagram_paths_before_retry(stored_paths, pre_retry_dir) -> list[str]:
    """Copy first-pass diagram PNG(s) to pre_retry once; originals stay in pcm_diagrams/."""
    pre_retry_path = Path(pre_retry_dir)
    pre_retry_path.mkdir(parents=True, exist_ok=True)
    backed_up: list[str] = []
    for path in load_pcm_diagram_png_paths(stored_paths):
        src = Path(path)
        if not src.is_file():
            continue
        dest = pre_retry_path / src.name
        if not dest.is_file():
            dest.write_bytes(src.read_bytes())
        backed_up.append(str(dest.resolve()))
    return backed_up


def materialize_pcm_diagram_retry_svgs(
    svg_code,
    retry_dir,
    row_index: int,
    *,
    padding: float | None = 16.0,
    scale: float = 2.0,
) -> list[str]:
    """Render retry SVG(s) to pcm_diagrams_retry/ (always overwrite)."""
    return materialize_pcm_diagram_pngs_padded(
        svg_code,
        retry_dir,
        row_index,
        skip_existing=False,
        padding=padding,
        scale=scale,
    )


def load_effective_pcm_diagram_png_paths(
    row,
    *,
    prefer_retry: bool = True,
    row_index: int | None = None,
) -> list[str]:
    """Return retry diagram paths when present, else first-pass pcm_diagram_paths."""
    retry_paths: list[str] = []
    if prefer_retry:
        retry_paths = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths_retry"))
        if retry_paths and all(Path(path).is_file() for path in retry_paths):
            paths = retry_paths
        else:
            paths = []
    else:
        paths = []
    if not paths:
        first_pass = load_pcm_diagram_png_paths(row.get("pcm_diagram_paths"))
        if first_pass and all(Path(path).is_file() for path in first_pass):
            paths = first_pass
        else:
            paths = retry_paths or first_pass
    if row_index is not None and paths and not pcm_diagram_paths_match_row(paths, row_index):
        raise ValueError(
            f"pcm diagram path(s) do not match CSV row {row_index}: {paths}"
        )
    return paths


def extract_pcm_diagram_svgs(text) -> list[str]:
    """Extract SVG strings from PCM generation/repair output (tagged or raw)."""
    if not text or not isinstance(text, str):
        return []
    cleaned = prepare_pcm_svg_code_for_parse(text).strip()
    if not cleaned:
        return []

    tagged = re.findall(
        r"<\s*diagram_(\d+)\s*>\s*(<svg[\s\S]*?</svg>)\s*</\s*diagram_\1\s*>",
        cleaned,
        re.IGNORECASE,
    )
    if tagged:
        tagged.sort(key=lambda pair: int(pair[0]))
        return [svg.strip() for _, svg in tagged]

    return [svg.strip() for svg in re.findall(r"(<svg[\s\S]*?</svg>)", cleaned, re.IGNORECASE)]


def format_pcm_svg_code_from_svgs(svg_strings: list[str]) -> str:
    """Format one or more SVG blocks for svg_code / svg_code_retry storage."""
    cleaned = [svg.strip() for svg in svg_strings if str(svg or "").strip()]
    if not cleaned:
        return ""
    if len(cleaned) == 1:
        return cleaned[0]
    parts = []
    for index, svg in enumerate(cleaned, start=1):
        parts.append(f"<diagram_{index}>\n\n{svg}\n\n</diagram_{index}>")
    return "\n\n".join(parts)


def normalize_pcm_repair_output(raw_text, expected_diagram_count: int = 1) -> str:
    """Parse repair model output into stored svg_code_retry format."""
    svg_strings = extract_pcm_diagram_svgs(raw_text)
    if not svg_strings:
        return ""
    if expected_diagram_count > 1 and len(svg_strings) != expected_diagram_count:
        return ""
    return format_pcm_svg_code_from_svgs(svg_strings)


def prepare_solution_with_diagram_segments(solution_with_image, diagram_png_paths) -> list:
    """Split solution on diagram placeholders; inject PNG(s) in placeholder order."""
    paths = [Path(p) for p in diagram_png_paths if str(p or "").strip()]
    if not paths:
        raise ValueError("No diagram PNG paths provided")

    text = "" if solution_with_image is None or pd.isna(solution_with_image) else str(solution_with_image).strip()
    matches = list(DIAGRAM_PLACEHOLDER_RE.finditer(text))

    if not matches:
        segments: list = []
        if text.strip():
            segments.append(("text", text))
        for path in paths:
            segments.append(("png", load_diagram_png_file(path)))
        if not segments:
            raise ValueError("No exportable solution content")
        return segments

    segments = []
    cursor = 0
    diagram_idx = 0
    for match in matches:
        before = text[cursor : match.start()]
        if before.strip():
            segments.append(("text", before))
        if diagram_idx < len(paths):
            segments.append(("png", load_diagram_png_file(paths[diagram_idx])))
            diagram_idx += 1
        cursor = match.end()

    tail = text[cursor:]
    if tail.strip():
        segments.append(("text", tail))

    while diagram_idx < len(paths):
        segments.append(("png", load_diagram_png_file(paths[diagram_idx])))
        diagram_idx += 1

    if not segments:
        raise ValueError("No exportable solution content")
    return segments


def render_solution_with_diagrams_png(solution_with_image, diagram_png_paths) -> bytes:
    """Render solution_with_image + one or more diagram PNGs to a stacked PNG."""
    segments = prepare_solution_with_diagram_segments(solution_with_image, diagram_png_paths)
    return export_column_png_bytes(segments)


def _normalize_export_field(value) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    return str(value).strip()


def render_pipeline_solution_composite_png(
    row,
    row_index: int,
    *,
    prefer_retry: bool = False,
) -> bytes:
    """Render solution_with_image + row-aligned diagram PNG(s) for judge/usefulness."""
    solution_text = _normalize_export_field(row.get("solution_with_image"))
    if not solution_text:
        raise ValueError(f"Row {row_index} missing solution_with_image")

    subject = _normalize_export_field(row.get("subject")).lower()
    if subject == "biology":
        gpt_column = "gpt_image_path_retry" if prefer_retry else "gpt_image_path"
        diagram_path = _normalize_export_field(row.get(gpt_column))
        if not diagram_path:
            raise ValueError(f"Row {row_index} missing {gpt_column}")
        return render_bio_solution_png(solution_text, diagram_path)

    diagram_paths = load_effective_pcm_diagram_png_paths(
        row,
        prefer_retry=prefer_retry,
        row_index=row_index,
    )
    if not diagram_paths:
        raise ValueError(f"Row {row_index} missing pcm diagram PNG(s)")
    return render_solution_with_diagrams_png(solution_text, diagram_paths)
