import stat

import pytest
from PIL import Image, ImageDraw

from hockey_db.logo_cleanup import clean_logo


def _make_emblem_on_white(path, *, fmt="PNG"):
    """Synthetic shield: dark outer stroke, coloured body, enclosed white interior circle."""
    img = Image.new("RGB", (120, 120), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    draw.ellipse((15, 15, 105, 105), fill=(15, 25, 40), outline=(10, 10, 10), width=4)
    draw.pieslice((24, 24, 96, 96), start=180, end=360, fill=(200, 30, 30))
    draw.pieslice((24, 24, 96, 96), start=0, end=180, fill=(20, 80, 180))
    draw.ellipse((46, 46, 74, 74), fill=(255, 255, 255))
    if fmt == "JPEG":
        img.save(path, format="JPEG", quality=92)
    else:
        img.save(path, format="PNG")


def test_already_transparent_png_is_pixel_identical(tmp_path):
    src = tmp_path / "src.png"
    dest = tmp_path / "out" / "clean.png"
    img = Image.new("RGBA", (80, 80), (0, 0, 0, 0))
    draw = ImageDraw.Draw(img)
    draw.rectangle((16, 16, 64, 64), fill=(180, 20, 40, 255))
    draw.rectangle((28, 28, 52, 52), fill=(250, 250, 250, 255))
    draw.ellipse((34, 34, 46, 46), fill=(20, 60, 180, 180))
    img.save(src, format="PNG")
    original_pixels = list(img.getdata())

    res = clean_logo(src, dest)
    assert res["ok"] is True
    assert res["mode"] == "already_transparent"
    assert res["primary"] is not None
    assert 0.05 <= res["opaque_ratio"] <= 0.98
    assert dest.is_file()
    assert stat.S_IMODE(dest.stat().st_mode) == 0o644

    cleaned = Image.open(dest)
    assert cleaned.mode == "RGBA"
    assert list(cleaned.getdata()) == original_pixels


@pytest.mark.parametrize("ext,fmt", [("png", "PNG"), ("jpg", "JPEG")])
def test_solid_white_background_removed_preserving_enclosed_white(tmp_path, ext, fmt):
    src = tmp_path / f"emblem.{ext}"
    dest = tmp_path / "cleaned" / "emblem.png"
    _make_emblem_on_white(src, fmt=fmt)

    res = clean_logo(src, dest)
    assert res["ok"] is True
    assert res["mode"] == "white_removed"
    assert res["primary"] is not None
    assert res["secondary"] is not None
    assert 0.08 <= res["opaque_ratio"] <= 0.97
    assert dest.is_file()
    assert stat.S_IMODE(dest.stat().st_mode) == 0o644

    cleaned = Image.open(dest).convert("RGBA")
    for corner in ((0, 0), (119, 0), (0, 119), (119, 119)):
        assert cleaned.getpixel(corner)[3] == 0
    center = cleaned.getpixel((60, 60))
    assert center[3] == 255
    assert min(center[:3]) >= 240


def test_coloured_and_gradient_background_rejected(tmp_path):
    src_solid = tmp_path / "blue_box.png"
    dest_solid = tmp_path / "blue_out.png"
    img = Image.new("RGB", (80, 80), (20, 60, 140))
    ImageDraw.Draw(img).ellipse((20, 20, 60, 60), fill=(255, 255, 255))
    img.save(src_solid, format="PNG")

    res = clean_logo(src_solid, dest_solid)
    assert res == {"ok": False, "reason": "non_uniform_background"}
    assert not dest_solid.exists()

    src_grad = tmp_path / "grad.png"
    dest_grad = tmp_path / "grad_out.png"
    grad = Image.new("RGB", (80, 80))
    for y in range(80):
        for x in range(80):
            grad.putpixel((x, y), (255 - y * 2, 255 - y * 2, 255 - y))
    grad.save(src_grad, format="PNG")

    res_grad = clean_logo(src_grad, dest_grad)
    assert res_grad == {"ok": False, "reason": "non_uniform_background"}
    assert not dest_grad.exists()


def test_tiny_and_bad_aspect_and_unreadable_rejected(tmp_path):
    tiny = tmp_path / "tiny.png"
    Image.new("RGBA", (24, 24), (255, 255, 255, 255)).save(tiny, format="PNG")
    out = tmp_path / "out.png"
    assert clean_logo(tiny, out) == {"ok": False, "reason": "too_small"}
    assert not out.exists()

    wide = tmp_path / "wide.png"
    Image.new("RGBA", (200, 32), (255, 255, 255, 255)).save(wide, format="PNG")
    assert clean_logo(wide, out) == {"ok": False, "reason": "bad_aspect"}
    assert not out.exists()

    corrupt = tmp_path / "corrupt.png"
    corrupt.write_bytes(b"not an image at all")
    assert clean_logo(corrupt, out) == {"ok": False, "reason": "unreadable"}
    assert not out.exists()


def test_almost_all_white_coverage_rejected(tmp_path):
    src = tmp_path / "mostly_white.png"
    dest = tmp_path / "mostly_white_out.png"
    img = Image.new("RGB", (100, 100), (255, 255, 255))
    ImageDraw.Draw(img).rectangle((45, 45, 55, 55), fill=(20, 20, 20))
    img.save(src, format="PNG")

    res = clean_logo(src, dest)
    assert res == {"ok": False, "reason": "coverage_out_of_range"}
    assert not dest.exists()


def test_monochrome_logo_on_white_has_none_colours(tmp_path):
    src = tmp_path / "mono.png"
    dest = tmp_path / "mono_out.png"
    img = Image.new("RGB", (80, 80), (255, 255, 255))
    ImageDraw.Draw(img).ellipse((15, 15, 65, 65), fill=(30, 30, 30))
    img.save(src, format="PNG")

    res = clean_logo(src, dest)
    assert res["ok"] is True
    assert res["mode"] == "white_removed"
    assert res["primary"] is None
    assert res["secondary"] is None
    assert dest.is_file()
