"""The portal's first workflow is the README's, which CI follows literally (scripts/ci/quickstart.py)."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _code(path: str, start: str, end: str) -> list[str]:
    section = (ROOT / path).read_text(encoding="utf-8").split(start, 1)[1].split(end, 1)[0]
    return [body for _, body in re.findall(r"(?ms)^```(\w+)\n(.*?)^```$", section)]


def test_the_portal_shows_the_first_workflow_of_the_readme() -> None:
    readme = _code("README.md", "\n## Run your first workflow\n", "\n## ")
    assert len(readme) == 5
    assert _code("docs/index.md", "\n## Run your first local workflow\n", "\n</section>") == readme
