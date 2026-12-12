"""Prevent the long-lived Gateway entrypoint from hiding later helper definitions."""
from __future__ import annotations

import ast
import os
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
ENTRYPOINT = Path(os.environ.get("STOCKAGENT_DISCORD_ENTRYPOINT_UNDER_TEST")
                  or ROOT / "services/discord_bot/bot.py")


def test_scheduled_signal_helpers_are_defined_before_blocking_main():
    tree = ast.parse(ENTRYPOINT.read_text(encoding="utf-8"), filename=str(ENTRYPOINT))
    top_level = tree.body
    startup = [node for node in top_level if isinstance(node, ast.If)
               and isinstance(node.test, ast.Compare)
               and isinstance(node.test.left, ast.Name)
               and node.test.left.id == "__name__"
               and any(isinstance(value, ast.Constant) and value.value == "__main__"
                       for value in node.test.comparators)]
    assert len(startup) == 1
    startup_line = startup[0].lineno
    for name in ("_finish_scheduled_cpu_projection", "_run_market_signal_model_owned"):
        declarations = [node for node in top_level
                        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name]
        assert len(declarations) == 1
        assert declarations[0].lineno < startup_line, f"{name} is unreachable while Gateway runs"
