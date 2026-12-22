"""Put the marked lines of examples/order.py on the portal's start page (an MkDocs hook)."""
from __future__ import annotations

import re
import textwrap
from html import escape
from pathlib import Path
from typing import Any


def excerpt(source: str, comment: str = "#") -> str:
    """Return the lines between `homepage:start` and `homepage:end`."""
    mark = re.escape(comment)
    blocks = re.findall(rf'^[ \t]*{mark} homepage:start\n(.*?)^[ \t]*{mark} homepage:end$', source, re.M | re.S)
    if not blocks:
        raise ValueError('the example has no homepage:start and homepage:end lines')
    return '\n\n'.join(textwrap.dedent(block).strip('\n') for block in blocks).expandtabs(4)


def render(code: str, comment: str = "#") -> str:
    """Give every line its indent, so that a narrow screen can wrap it."""
    token = re.compile(rf'(?P<comment>{re.escape(comment)}.*)|(?P<string>"[^"]*")')

    def highlight(line: str) -> str:
        html, position = '', 0
        for match in token.finditer(line):
            html += escape(line[position:match.start()])
            html += f'<span class="dw-code-{match.lastgroup}">{escape(match[0])}</span>'
            position = match.end()
        return html + escape(line[position:])

    return ''.join(
        f'<span class="dw-code-line" style="--indent:{len(line) - len(line.lstrip())}">{highlight(line)}\n</span>'
        for line in code.splitlines())


EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "order.py"


def on_page_content(html: str, page: Any, **_: Any) -> str:
    """Fill the code box of the start page after Markdown has rendered it."""
    if page.file.src_uri != "index.md":
        return html
    box = '<code id="dw-example-code"></code>'
    if html.count(box) != 1:
        raise ValueError("The start page needs one empty code box for the example")
    code = excerpt(EXAMPLE.read_text(encoding="utf-8"))
    # The theme's copy button would add an empty line after every line without data-copy.
    return html.replace(box, f'<code id="dw-example-code" data-copy="{escape(code)}">{render(code)}</code>')
