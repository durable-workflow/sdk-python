"""A page asks for a stylesheet by its content, because the CDN keeps the file for hours."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import asset_versions  # noqa: E402


def test_a_changed_stylesheet_gets_a_new_address(tmp_path: Path) -> None:
    (tmp_path / "css").mkdir()
    (tmp_path / "guide").mkdir()
    style = tmp_path / "css/layout.css"
    page = tmp_path / "guide/index.html"
    theme = '<link rel="stylesheet" href="../css/main.0123abcd.min.css"><script src="https://example.com/a.js"></script>'
    source = f'<link rel="stylesheet" href="../css/layout.css">{theme}'
    (tmp_path / "css/main.0123abcd.min.css").write_text("b {}")

    addresses = []
    for content in ("a {}", "a { color: red }"):
        style.write_text(content)
        page.write_text(source)
        asset_versions.on_post_build({"site_dir": str(tmp_path)})
        assert page.read_text().endswith(theme)
        addresses.append(page.read_text().split('"')[3])

    assert addresses[0].startswith("../css/layout.css?v=")
    assert addresses[0] != addresses[1]
