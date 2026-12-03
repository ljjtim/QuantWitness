from __future__ import annotations

import ast
import importlib.util
from pathlib import Path


SOURCE_ROOT = Path(__file__).parents[1] / "src" / "research_pipeline"
BOUNDARY_PACKAGES = {"runtime", "results", "evidence"}


def test_runtime_results_evidence_do_not_share_any_import_scc() -> None:
    graph = _package_graph()
    offending = [
        component
        for component in _strongly_connected_components(graph)
        if len(component & BOUNDARY_PACKAGES) > 1
    ]
    assert not offending, f"runtime/results/evidence 依赖环未解除: {offending}"


def _package_graph() -> dict[str, set[str]]:
    graph: dict[str, set[str]] = {}
    for path in SOURCE_ROOT.rglob("*.py"):
        relative = path.relative_to(SOURCE_ROOT)
        owner = relative.parts[0] if len(relative.parts) > 1 else "__root__"
        graph.setdefault(owner, set())
        module_parts = list(relative.with_suffix("").parts)
        if module_parts[-1] == "__init__":
            module_parts.pop()
        module_name = ".".join(("research_pipeline", *module_parts))
        package_name = module_name if path.name == "__init__.py" else module_name.rpartition(".")[0]
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            targets = []
            if isinstance(node, ast.Import):
                targets.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                if node.level:
                    try:
                        targets.append(importlib.util.resolve_name(
                            "." * node.level + (node.module or ""), package_name,
                        ))
                    except (ImportError, ValueError):
                        continue
                elif node.module:
                    targets.append(node.module)
            for target in targets:
                parts = target.split(".")
                if len(parts) >= 2 and parts[0] == "research_pipeline":
                    dependency = parts[1]
                    graph.setdefault(dependency, set())
                    if dependency != owner:
                        graph[owner].add(dependency)
    return graph


def _strongly_connected_components(graph: dict[str, set[str]]) -> list[set[str]]:
    index = 0
    indices: dict[str, int] = {}
    lowlinks: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    result: list[set[str]] = []

    def visit(node: str) -> None:
        nonlocal index
        indices[node] = index
        lowlinks[node] = index
        index += 1
        stack.append(node)
        on_stack.add(node)
        for target in graph.get(node, set()):
            if target not in indices:
                visit(target)
                lowlinks[node] = min(lowlinks[node], lowlinks[target])
            elif target in on_stack:
                lowlinks[node] = min(lowlinks[node], indices[target])
        if lowlinks[node] == indices[node]:
            component = set()
            while True:
                current = stack.pop()
                on_stack.remove(current)
                component.add(current)
                if current == node:
                    break
            result.append(component)

    for node in sorted(graph):
        if node not in indices:
            visit(node)
    return result
