"""Checks of conventions that the test suite itself must follow."""

from __future__ import annotations

import ast
import inspect
from pathlib import Path

import awswrangler as wr

_TESTS_DIR = Path(__file__).parent

_ATHENA_FUNCTIONS_WITH_WORKGROUP = {
    name
    for name, function in inspect.getmembers(wr.athena, callable)
    if not name.startswith("_") and "workgroup" in inspect.signature(function).parameters
}


def _is_athena_call(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in _ATHENA_FUNCTIONS_WITH_WORKGROUP
        and isinstance(node.func.value, ast.Attribute)
        and node.func.value.attr == "athena"
    )


def _passes_workgroup_positionally(call: ast.Call) -> bool:
    parameters = list(inspect.signature(getattr(wr.athena, call.func.attr)).parameters)  # type: ignore[attr-defined]
    return len(call.args) > parameters.index("workgroup")


def _chooses_workgroup(call: ast.Call, enclosing_function: ast.FunctionDef) -> bool:
    keyword_names = {keyword.arg for keyword in call.keywords}
    passes_workgroup = "workgroup" in keyword_names or _passes_workgroup_positionally(call)
    mentions_workgroup_key = any(
        isinstance(node, ast.Constant) and node.value == "workgroup" for node in ast.walk(enclosing_function)
    )
    passes_kwargs_with_workgroup = None in keyword_names and mentions_workgroup_key
    return passes_workgroup or passes_kwargs_with_workgroup


def _configures_default_workgroup(function: ast.FunctionDef) -> bool:
    return any(
        isinstance(node, ast.Assign) and any(ast.unparse(target) == "wr.config.workgroup" for target in node.targets)
        for node in ast.walk(function)
    )


def _module_level_functions(tree: ast.Module) -> list[ast.FunctionDef]:
    functions: list[ast.FunctionDef] = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            functions.append(node)
        elif isinstance(node, ast.ClassDef):
            functions.extend(child for child in node.body if isinstance(child, ast.FunctionDef))
    return functions


def test_athena_calls_use_test_controlled_workgroups() -> None:
    """Every Athena call in the tests must pick a workgroup created by the tests (e.g. ``athena_workgroup``).

    Without a workgroup, queries run in the account's ``primary`` workgroup, whose configuration (e.g. where query
    results are stored) the tests don't control.
    """
    offending_calls: list[str] = []
    for path in sorted(_TESTS_DIR.glob("test_*.py")):
        tree = ast.parse(path.read_text())
        for function in _module_level_functions(tree):
            if _configures_default_workgroup(function):
                continue
            for node in ast.walk(function):
                if _is_athena_call(node) and not _chooses_workgroup(node, function):
                    offending_calls.append(f"{path.name}:{node.lineno} {ast.unparse(node.func)}")
    assert offending_calls == []
