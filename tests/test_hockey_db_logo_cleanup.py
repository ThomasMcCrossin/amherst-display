import stat

import pytest
from PIL import Image, ImageDraw

from hockey_db.logo_cleanup import clean_logo


def _make_emblem_on_white(path, *, fmt="PNG"):
    """Synthetic shield: dark outer stroke, coloured body, enclosed white interior circle."""
    img = Image.new("RGB", (320, 320), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    draw.ellipse((40, 40, 280, 280), fill=(15, 25, 40), outline=(10, 10, 10), width=10)
    draw.pieslice((64, 64, 256, 256), start=180, end=360, fill=(200, 30, 30))
    draw.pieslice((64, 64, 256, 256), start=0, end=180, fill=(20, 80, 180))
    draw.ellipse((128, 128, 192, 192), fill=(255, 255, 255))
    if fmt == "JPEG":
        img.save(path, format="JPEG", quality=92)
    else:
        img.save(path, format="PNG")


def test_already_transparent_png_is_pixel_identical(tmp_path):
    src = tmp_path / "src.png"
    dest = tmp_path / "out" / "clean.png"
    img = Image.new("RGBA", (320, 320), (0, 0, 0, 0))
    draw = ImageDraw.Draw(img)
    draw.rectangle((64, 64, 256, 256), fill=(180, 20, 40, 255))
    draw.rectangle((112, 112, 208, 208), fill=(250, 250, 250, 255))
    draw.ellipse((136, 136, 184, 184), fill=(20, 60, 180, 180))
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
    for corner in ((0, 0), (319, 0), (0, 319), (319, 319)):
        assert cleaned.getpixel(corner)[3] == 0
    center = cleaned.getpixel((160, 160))
    assert center[3] == 255
    assert min(center[:3]) >= 240


def test_white_tile_with_rounded_transparent_corners_not_already_transparent(tmp_path):
    src = tmp_path / "rounded_tile.png"
    dest = tmp_path / "cleaned_tile.png"
    img = Image.new("RGBA", (320, 320), (0, 0, 0, 0))
    draw = ImageDraw.Draw(img)
    draw.rounded_rectangle((0, 0, 319, 319), radius=20, fill=(255, 255, 255, 255))
    draw.ellipse((60, 60, 260, 260), fill=(15, 25, 40, 255))
    draw.pieslice((80, 80, 240, 240), start=180, end=360, fill=(200, 30, 30, 255))
    draw.pieslice((80, 80, 240, 240), start=0, end=180, fill=(20, 80, 180, 255))
    img.save(src, format="PNG")

    res = clean_logo(src, dest)
    assert res["mode"] != "already_transparent"
    assert res["ok"] is True
    assert res["mode"] == "white_removed"
    cleaned = Image.open(dest).convert("RGBA")
    for edge_pt in ((160, 0), (160, 319), (0, 160), (319, 160), (25, 25), (295, 295)):
        assert cleaned.getpixel(edge_pt)[3] == 0
    assert cleaned.getpixel((160, 120))[3] == 255


def test_coloured_and_gradient_background_rejected(tmp_path):
    src_solid = tmp_path / "blue_box.png"
    dest_solid = tmp_path / "blue_out.png"
    img = Image.new("RGB", (320, 320), (20, 60, 140))
    ImageDraw.Draw(img).ellipse((80, 80, 240, 240), fill=(255, 255, 255))
    img.save(src_solid, format="PNG")

    res = clean_logo(src_solid, dest_solid)
    assert res == {"ok": False, "reason": "non_uniform_background"}
    assert not dest_solid.exists()

    src_grad = tmp_path / "grad.png"
    dest_grad = tmp_path / "grad_out.png"
    grad = Image.new("RGB", (320, 320))
    for y in range(320):
        for x in range(320):
            grad.putpixel((x, y), (255 - y // 2, 255 - y // 2, 255 - y // 4))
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

    for size in ((50, 50), (120, 120)):
        low_res = tmp_path / f"low_{size[0]}.png"
        Image.new("RGBA", size, (200, 40, 40, 255)).save(low_res, format="PNG")
        assert clean_logo(low_res, out) == {"ok": False, "reason": "low_resolution"}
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
    img = Image.new("RGB", (320, 320), (255, 255, 255))
    ImageDraw.Draw(img).rectangle((144, 144, 176, 176), fill=(20, 20, 20))
    img.save(src, format="PNG")

    res = clean_logo(src, dest)
    assert res == {"ok": False, "reason": "coverage_out_of_range"}
    assert not dest.exists()


def test_monochrome_logo_on_white_has_none_colours(tmp_path):
    src = tmp_path / "mono.png"
    dest = tmp_path / "mono_out.png"
    img = Image.new("RGB", (320, 320), (255, 255, 255))
    ImageDraw.Draw(img).ellipse((60, 60, 260, 260), fill=(30, 30, 30))
    img.save(src, format="PNG")

    res = clean_logo(src, dest)
    assert res["ok"] is True
    assert res["mode"] == "white_removed"
    assert res["primary"] is None
    assert res["secondary"] is None
    assert dest.is_file()
