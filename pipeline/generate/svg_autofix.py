"""Cheap SVG repairs tried before giving up on a PNG. Used only after a render is rejected."""

from __future__ import annotations

import sys as _sys
from pathlib import Path as _BootPath
_boot = _BootPath(__file__).resolve().parent
while _boot.name != "pipeline" and _boot != _boot.parent:
    _boot = _boot.parent
if str(_boot) not in _sys.path:
    _sys.path.insert(0, str(_boot))
import repo_root as _repo_root
_repo_root.install()

import re

# SVG paints these black when no fill is set.
FILLABLE_SHAPES = {"circle", "ellipse", "rect", "polygon", "polyline", "path"}
# Shapes inside these must keep their default fill (clip regions, markers, reusable defs).
KEEP_DEFAULT_FILL = {"defs", "clippath", "mask", "marker", "pattern", "symbol"}
# A small unfilled circle is almost always meant as a black point, not an outline.
DOT_MAX_RADIUS = 4.0

_TAG = re.compile(r"<(/?)([A-Za-z][\w:.-]*)((?:\s[^<>]*?)?)(/?)>", re.DOTALL)
_STYLE_FILL = re.compile(r"style\s*=\s*([\"'])[^\"']*\bfill\s*:", re.IGNORECASE)
_FILL_ATTR = re.compile(r"(?:^|\s)fill\s*=", re.IGNORECASE)
_CLASS_ATTR = re.compile(r"((?:^|\s)class\s*=\s*)([\"'])(.*?)\2", re.IGNORECASE | re.DOTALL)
_ID_ATTR = re.compile(r"(?:^|\s)id\s*=\s*([\"'])(.*?)\1", re.IGNORECASE)
_R_ATTR = re.compile(r"(?:^|\s)r\s*=\s*[\"']\s*([0-9.]+)", re.IGNORECASE)
_STYLE_BLOCK = re.compile(r"<style\b[^>]*>(.*?)</style>", re.IGNORECASE | re.DOTALL)
_CSS_RULE = re.compile(r"([^{}]+)\{([^{}]*)\}")
_CSS_FILL = re.compile(r"(?:^|[;\s{])fill\s*:", re.IGNORECASE)


class _Css:
    def __init__(self, svg: str):
        self.classes: set[str] = set()
        self.fill_classes: set[str] = set()
        self.fill_ids: set[str] = set()
        self.fill_tags: set[str] = set()
        self.fill_all = False
        for block in _STYLE_BLOCK.findall(svg):
            block = re.sub(r"/\*.*?\*/", "", block, flags=re.DOTALL)
            for selectors, body in _CSS_RULE.findall(block):
                has_fill = bool(_CSS_FILL.search(" " + body))
                for sel in selectors.split(","):
                    sel = sel.strip()
                    names = re.findall(r"\.([\w-]+)", sel)
                    self.classes.update(names)
                    if not has_fill:
                        continue
                    last = sel.split()[-1] if sel.split() else ""
                    self.fill_classes.update(re.findall(r"\.([\w-]+)", last))
                    self.fill_ids.update(re.findall(r"#([\w-]+)", last))
                    tag = re.match(r"^([A-Za-z][\w-]*)", last)
                    if tag:
                        self.fill_tags.add(tag.group(1).lower())
                    if last == "*":
                        self.fill_all = True

    def fills(self, tag: str, attrs: str) -> bool:
        if self.fill_all or tag in self.fill_tags:
            return True
        m = _CLASS_ATTR.search(attrs)
        if m and any(c in self.fill_classes for c in m.group(3).split()):
            return True
        m = _ID_ATTR.search(attrs)
        return bool(m and m.group(2).strip() in self.fill_ids)

    def repair_class_value(self, value: str) -> str:
        """Rejoin a class name the model split with whitespace, e.g. 'geom-\\ncircle'."""
        tokens = value.split()
        if len(tokens) < 2:
            return value
        out: list[str] = []
        i = 0
        while i < len(tokens):
            joined = None
            for j in range(min(len(tokens), i + 3), i + 1, -1):
                candidate = "".join(tokens[i:j])
                if candidate in self.classes and not all(t in self.classes for t in tokens[i:j]):
                    joined = (candidate, j)
                    break
            if joined:
                out.append(joined[0])
                i = joined[1]
            else:
                out.append(tokens[i])
                i += 1
        return " ".join(out)


def _sets_fill(attrs: str) -> bool:
    return bool(_FILL_ATTR.search(attrs) or _STYLE_FILL.search(attrs))


def fix_unfilled_black_shapes(svg: str) -> tuple[str, dict[str, int]]:
    """Repair shapes that render as solid black because they got no fill.

    1. Rejoin class names split by whitespace when the joined name is defined in <style>.
    2. Add fill="none" to shapes still without fill from attribute, style, CSS, or a parent.

    Leaves alone: shapes inside defs / clipPath / mask / marker / pattern / symbol,
    and small circles (points meant to be black dots).
    Returns (svg, {"class_repaired": n, "fill_none": n}).
    """
    text = str(svg or "")
    css = _Css(text)
    stack: list[tuple[str, bool, bool]] = []
    out: list[str] = []
    stats = {"class_repaired": 0, "fill_none": 0}
    pos = 0
    for m in _TAG.finditer(text):
        closing, name, attrs, self_close = m.group(1), m.group(2), m.group(3) or "", m.group(4)
        tag = name.split(":")[-1].lower()
        out.append(text[pos : m.start()])
        pos = m.end()
        if closing:
            for i in range(len(stack) - 1, -1, -1):
                if stack[i][0] == tag:
                    del stack[i:]
                    break
            out.append(m.group(0))
            continue

        cm = _CLASS_ATTR.search(attrs)
        if cm and css.classes:
            fixed_value = css.repair_class_value(cm.group(3))
            if fixed_value != " ".join(cm.group(3).split()):
                attrs = attrs[: cm.start()] + f"{cm.group(1)}{cm.group(2)}{fixed_value}{cm.group(2)}" + attrs[cm.end() :]
                stats["class_repaired"] += 1

        own_fill = _sets_fill(attrs) or css.fills(tag, attrs)
        inherited = any(s[1] for s in stack)
        protected = any(s[2] for s in stack) or tag in KEEP_DEFAULT_FILL
        if tag in FILLABLE_SHAPES and not own_fill and not inherited and not protected:
            is_dot = False
            if tag == "circle":
                r = _R_ATTR.search(attrs)
                try:
                    is_dot = r is not None and float(r.group(1)) <= DOT_MAX_RADIUS
                except ValueError:
                    is_dot = False
            if not is_dot:
                attrs = attrs.rstrip() + ' fill="none"'
                stats["fill_none"] += 1
        end = "/>" if self_close else ">"
        out.append(f"<{name}{attrs}{end}" if attrs != (m.group(3) or "") else m.group(0))
        if not self_close and tag not in FILLABLE_SHAPES:
            stack.append((tag, own_fill, tag in KEEP_DEFAULT_FILL))
    out.append(text[pos:])
    return "".join(out), stats
