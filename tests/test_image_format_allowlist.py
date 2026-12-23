import ast
from pathlib import Path

import pytest
from PIL import Image, UnidentifiedImageError

from minor_hockey_kb import brands

ROOT = Path(__file__).resolve().parents[1]
SKIP_DIRS = {".git", "node_modules", ".venv", "venv"}


def _png(path):
    image = Image.new("RGBA", (24, 24), (0, 0, 0, 0))
    image.paste(Image.new("RGBA", (12, 12), (200, 30, 40, 255)), (6, 6))
    image.save(path, format="PNG")


def test_allowed_png_still_loads_through_brands(tmp_path):
    path = tmp_path / "logo.png"
    _png(path)
    found = brands.extract_colours(path)
    assert found["primary"].startswith("#C")


@pytest.mark.parametrize("real_format", ["JPEG", "WEBP"])
def test_web_format_captured_as_png_still_loads(tmp_path, real_format):
    path = tmp_path / "logo.png"
    Image.new("RGB", (24, 24), (200, 30, 40)).save(path, format=real_format)
    assert brands.extract_colours(path)["primary"].startswith("#C")


def test_tiff_renamed_png_is_refused_through_brands(tmp_path):
    path = tmp_path / "logo.png"
    Image.new("RGB", (24, 24), (200, 30, 40)).save(path, format="TIFF")
    with pytest.raises(UnidentifiedImageError):
        brands.extract_colours(path)


def test_every_non_test_image_open_passes_formats():
    checked = []
    for path in ROOT.rglob("*.py"):
        rel = path.relative_to(ROOT)
        if any(part in SKIP_DIRS for part in rel.parts):
            continue
        if "tests" in rel.parts or path.name.startswith("test_"):
            continue
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            if node.func.attr != "open" or not isinstance(node.func.value, ast.Name):
                continue
            if node.func.value.id != "Image":
                continue
            checked.append((rel, node.lineno))
            formats = [kw for kw in node.keywords if kw.arg == "formats"]
            assert formats, f"Image.open without formats= at {rel}:{node.lineno}"
            assert not (isinstance(formats[0].value, ast.Constant) and formats[0].value.value is None), \
                f"Image.open with formats=None at {rel}:{node.lineno}"
    assert len(checked) >= 6
