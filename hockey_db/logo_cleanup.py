"""Safe exterior white-background cleanup for automatically collected team logos."""

from __future__ import annotations

import os
import tempfile
from collections import deque
from pathlib import Path

from minor_hockey_kb.brands import extract_colours

ALLOWED_FORMATS = ("PNG", "JPEG", "WEBP")
MIN_SIDE = 32
MIN_LOGO_LONG_SIDE = 300
MAX_ASPECT = 5.0


def _is_near_white(r: int, g: int, b: int, a: int, min_ch: int = 232, max_spread: int = 20) -> bool:
    return a >= 200 and min(r, g, b) >= min_ch and (max(r, g, b) - min(r, g, b)) <= max_spread


def _border_coords(w: int, h: int) -> list[tuple[int, int]]:
    coords = [(x, 0) for x in range(w)]
    if h > 1:
        coords.extend((x, h - 1) for x in range(w))
    for y in range(1, h - 1):
        coords.append((0, y))
        if w > 1:
            coords.append((w - 1, y))
    return coords


def _corner_patches(w: int, h: int) -> list[list[tuple[int, int]]]:
    if w >= 4 and h >= 4:
        return [
            [(0, 0), (1, 0), (0, 1), (1, 1)],
            [(w - 2, 0), (w - 1, 0), (w - 2, 1), (w - 1, 1)],
            [(0, h - 2), (1, h - 2), (0, h - 1), (1, h - 1)],
            [(w - 2, h - 2), (w - 1, h - 2), (w - 2, h - 1), (w - 1, h - 1)],
        ]
    return [[(0, 0)], [(w - 1, 0)], [(0, h - 1)], [(w - 1, h - 1)]]


def _opaque_ratio(buf: bytearray | bytes, total_pixels: int) -> float:
    opaque = sum(1 for i in range(3, len(buf), 4) if buf[i] >= 128)
    return opaque / total_pixels


def _write_png_atomic(image: Image.Image, dest_path: Path) -> None:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=dest_path.parent, prefix=".logo-", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as handle:
            image.save(handle, format="PNG")
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, dest_path)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise


def clean_logo(src_path: Path, dest_path: Path) -> dict:
    """Validate and optionally strip a solid near-white exterior background.

    Writes an RGBA PNG atomically to ``dest_path`` only when cleanup succeeds.
    """
    src_path = Path(src_path)
    dest_path = Path(dest_path)
    from PIL import Image

    try:
        with Image.open(src_path, formats=ALLOWED_FORMATS) as opened:
            image = opened.convert("RGBA")
    except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
        return {"ok": False, "reason": "unreadable"}

    w, h = image.size
    if min(w, h) < MIN_SIDE:
        return {"ok": False, "reason": "too_small"}
    if max(w, h) / min(w, h) > MAX_ASPECT:
        return {"ok": False, "reason": "bad_aspect"}
    if max(w, h) < MIN_LOGO_LONG_SIDE:
        return {"ok": False, "reason": "low_resolution"}

    buf = bytearray(image.tobytes())
    total_pixels = w * h

    def px(x: int, y: int) -> tuple[int, int, int, int]:
        idx = (y * w + x) * 4
        return buf[idx], buf[idx + 1], buf[idx + 2], buf[idx + 3]

    corners = _corner_patches(w, h)
    border = _border_coords(w, h)
    border_len = len(border)

    all_corners_transparent = all(
        all(px(x, y)[3] < 32 for x, y in patch) for patch in corners
    )
    transparent_border = 0
    opaque_border = 0
    opaque_white_border = 0
    for x, y in border:
        r, g, b, a = px(x, y)
        if a < 32:
            transparent_border += 1
        else:
            opaque_border += 1
            if _is_near_white(r, g, b, a, min_ch=232, max_spread=20):
                opaque_white_border += 1

    border_white_ok = opaque_border == 0 or opaque_white_border <= 0.25 * opaque_border
    if all_corners_transparent and transparent_border >= 0.40 * border_len and border_white_ok:
        opaque_ratio = _opaque_ratio(buf, total_pixels)
        if opaque_ratio < 0.05 or opaque_ratio > 0.98:
            return {"ok": False, "reason": "coverage_out_of_range"}
        out_image = image
        mode = "already_transparent"
    else:
        def is_corner_or_border_bg(x: int, y: int) -> bool:
            r, g, b, a = px(x, y)
            return a < 32 or _is_near_white(r, g, b, a, min_ch=232, max_spread=20)

        all_corners_bg = all(
            all(is_corner_or_border_bg(x, y) for x, y in patch) for patch in corners
        )
        bg_border = sum(1 for x, y in border if is_corner_or_border_bg(x, y))
        if not (all_corners_bg and bg_border >= 0.80 * border_len):
            return {"ok": False, "reason": "non_uniform_background"}

        visited = bytearray(total_pixels)
        queue: deque[tuple[int, int]] = deque()
        for x, y in border:
            r, g, b, a = px(x, y)
            if a < 32 or _is_near_white(r, g, b, a, min_ch=228, max_spread=24):
                pos = y * w + x
                if not visited[pos]:
                    visited[pos] = 1
                    buf[pos * 4 + 3] = 0
                    queue.append((x, y))

        while queue:
            cx, cy = queue.popleft()
            if cx > 0:
                nx, ny = cx - 1, cy
                pos = ny * w + nx
                if not visited[pos]:
                    idx = pos * 4
                    if buf[idx + 3] < 32 or _is_near_white(buf[idx], buf[idx + 1], buf[idx + 2], buf[idx + 3],
                                                           min_ch=228, max_spread=24):
                        visited[pos] = 1
                        buf[idx + 3] = 0
                        queue.append((nx, ny))
            if cx + 1 < w:
                nx, ny = cx + 1, cy
                pos = ny * w + nx
                if not visited[pos]:
                    idx = pos * 4
                    if buf[idx + 3] < 32 or _is_near_white(buf[idx], buf[idx + 1], buf[idx + 2], buf[idx + 3],
                                                           min_ch=228, max_spread=24):
                        visited[pos] = 1
                        buf[idx + 3] = 0
                        queue.append((nx, ny))
            if cy > 0:
                nx, ny = cx, cy - 1
                pos = ny * w + nx
                if not visited[pos]:
                    idx = pos * 4
                    if buf[idx + 3] < 32 or _is_near_white(buf[idx], buf[idx + 1], buf[idx + 2], buf[idx + 3],
                                                           min_ch=228, max_spread=24):
                        visited[pos] = 1
                        buf[idx + 3] = 0
                        queue.append((nx, ny))
            if cy + 1 < h:
                nx, ny = cx, cy + 1
                pos = ny * w + nx
                if not visited[pos]:
                    idx = pos * 4
                    if buf[idx + 3] < 32 or _is_near_white(buf[idx], buf[idx + 1], buf[idx + 2], buf[idx + 3],
                                                           min_ch=228, max_spread=24):
                        visited[pos] = 1
                        buf[idx + 3] = 0
                        queue.append((nx, ny))

        # 1-pass soft edge trim for anti-aliased fringe adjacent to flooded background.
        trim_positions: list[int] = []
        for y in range(h):
            row_off = y * w
            for x in range(w):
                pos = row_off + x
                if visited[pos]:
                    continue
                idx = pos * 4
                if not _is_near_white(buf[idx], buf[idx + 1], buf[idx + 2], buf[idx + 3],
                                      min_ch=236, max_spread=18):
                    continue
                if ((x > 0 and visited[pos - 1])
                        or (x + 1 < w and visited[pos + 1])
                        or (y > 0 and visited[pos - w])
                        or (y + 1 < h and visited[pos + w])):
                    trim_positions.append(pos)
        for pos in trim_positions:
            buf[pos * 4 + 3] = 0

        opaque_ratio = _opaque_ratio(buf, total_pixels)
        if opaque_ratio < 0.08 or opaque_ratio > 0.97:
            return {"ok": False, "reason": "coverage_out_of_range"}

        out_image = Image.frombytes("RGBA", (w, h), bytes(buf))
        mode = "white_removed"

    _write_png_atomic(out_image, dest_path)
    colours = extract_colours(dest_path) or {}
    return {
        "ok": True,
        "mode": mode,
        "primary": colours.get("primary"),
        "secondary": colours.get("secondary"),
        "opaque_ratio": round(opaque_ratio, 4),
    }
