"""Static checks on DAG files that run WITHOUT Airflow installed.

They parse the source with ``ast`` and enforce team conventions that are cheap to
check and expensive to violate: no metadata-DB or network calls at module level, no
dynamic start dates, tags and default_args everywhere. The full DagBag tests live in
``tests/dags/`` and run in CI where Airflow is installed.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
DAG_FILES = sorted(p for p in DAGS_DIR.glob("*.py") if not p.name.startswith("_"))

# Calls that hit the metadata DB, a secrets backend or the network when executed.
FORBIDDEN_TOP_LEVEL_CALLS = {"Variable.get", "BaseHook.get_connection", "requests.get"}
HEAVY_TOP_LEVEL_IMPORTS = {"pandas", "duckdb", "numpy", "sklearn", "torch"}


def _call_name(node: ast.Call) -> str:
    func = node.func
    parts = []
    while isinstance(func, ast.Attribute):
        parts.append(func.attr)
        func = func.value
    if isinstance(func, ast.Name):
        parts.append(func.id)
    return ".".join(reversed(parts))


def _module_level_nodes(tree: ast.Module):
    """Yield nodes executed at import time (skip function/class bodies)."""
    stack = list(tree.body)
    while stack:
        node = stack.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
            # Decorators and default arguments ARE evaluated at import time.
            if not isinstance(node, ast.Lambda):
                stack.extend(node.decorator_list)
            continue
        yield node
        stack.extend(ast.iter_child_nodes(node))


def test_there_are_dag_files():
    assert len(DAG_FILES) >= 3


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda p: p.name)
def test_dag_file_compiles(path):
    compile(path.read_text(), str(path), "exec")


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda p: p.name)
def test_no_expensive_calls_at_parse_time(path):
    tree = ast.parse(path.read_text())
    bad = [
        f"line {n.lineno}: {_call_name(n)}()"
        for n in _module_level_nodes(tree)
        if isinstance(n, ast.Call) and _call_name(n) in FORBIDDEN_TOP_LEVEL_CALLS
    ]
    assert not bad, f"move these into a task: {bad}"


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda p: p.name)
def test_no_heavy_imports_at_module_level(path):
    tree = ast.parse(path.read_text())
    heavy = []
    for node in tree.body:  # only true top-level statements
        if isinstance(node, ast.Import):
            heavy += [a.name for a in node.names if a.name.split(".")[0] in HEAVY_TOP_LEVEL_IMPORTS]
        elif isinstance(node, ast.ImportFrom) and node.module:
            if node.module.split(".")[0] in HEAVY_TOP_LEVEL_IMPORTS:
                heavy.append(node.module)
    assert not heavy, f"import these inside tasks to keep parsing fast: {heavy}"


@pytest.mark.parametrize("path", DAG_FILES, ids=lambda p: p.name)
def test_dag_conventions(path):
    source = path.read_text()
    tree = ast.parse(source)
    dag_calls = [
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.Call) and _call_name(n) in {"dag", "DAG"} and n.keywords
    ]
    assert dag_calls, "no @dag(...) / DAG(...) found"
    for call in dag_calls:
        kwargs = {k.arg: k.value for k in call.keywords}
        for required in ("dag_id", "schedule", "start_date", "catchup", "tags", "default_args"):
            assert required in kwargs, f"{path.name}: missing {required}="
        start = ast.unparse(kwargs["start_date"])
        assert "now" not in start and "today" not in start, "start_date must be static"
        assert isinstance(kwargs["catchup"], ast.Constant), "catchup must be explicit"
