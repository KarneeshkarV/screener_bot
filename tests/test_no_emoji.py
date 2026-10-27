"""Bot output carries no emoji and no em dash."""

from __future__ import annotations

import ast
import re
from pathlib import Path

from screener_bot.bot import BOT_COMMANDS, HELP_TEXT

# Emoji blocks, dingbats, misc technical symbols, the variation selector and
# zero-width joiner used to build emoji, plus the em dash (U+2014).
_FORBIDDEN = re.compile("[\U0001f000-\U0001faff☀-➿⌀-⏿⬀-⯿️‍—]")
_PACKAGE = Path(__file__).resolve().parent.parent / "screener_bot"


def _string_literals(path: Path) -> list[tuple[int, str]]:
    """String constants in ``path``, minus docstrings (never sent to a chat)."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    docstrings = {
        id(node.body[0].value)
        for node in ast.walk(tree)
        if isinstance(
            node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef
        )
        and node.body
        and isinstance(node.body[0], ast.Expr)
        and isinstance(node.body[0].value, ast.Constant)
    }
    return [
        (node.lineno, node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and id(node) not in docstrings
    ]


def test_source_string_literals_have_no_emoji() -> None:
    hits = [
        f"{path.name}:{line}: {value!r}"
        for path in sorted(_PACKAGE.rglob("*.py"))
        for line, value in _string_literals(path)
        if _FORBIDDEN.search(value)
    ]
    assert hits == []


def test_help_and_command_menu_have_no_emoji() -> None:
    assert not _FORBIDDEN.search(HELP_TEXT)
    for command in BOT_COMMANDS:
        assert not _FORBIDDEN.search(command.description)
