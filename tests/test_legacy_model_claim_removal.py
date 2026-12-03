"""旧单体模型与研究层 claim 不得重新成为活动入口。"""

import ast
from pathlib import Path

from research_pipeline.research import modeling, validation


def test_no_active_reference_to_legacy_model_or_claim_contract():
    root = Path(__file__).parents[1]
    retired_symbols = {"run_walk_forward_search", "WalkForwardSearchResult", "assess_claim"}
    assert not any(hasattr(modeling, name) for name in retired_symbols)
    assert not hasattr(validation, "ClaimAssessment")
    assert not hasattr(validation, "assess_claim")
    assert not (root / "src/research_pipeline/research/validation/claim_assessment.py").exists()
    hits = []
    for directory in (root / "src", root / "tests", root / "examples"):
        for path in directory.rglob("*.py"):
            if path == Path(__file__):
                continue
            tree = ast.parse(path.read_text(encoding="utf-8-sig"))
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.ClassDef, ast.Name, ast.Attribute)):
                    name = getattr(node, "name", getattr(node, "id", getattr(node, "attr", "")))
                    if name in retired_symbols:
                        hits.append(f"{path.relative_to(root)}:{node.lineno}:{name}")
                if isinstance(node, ast.ImportFrom) and (
                    node.module or ""
                ).endswith("research.validation.claim_assessment"):
                    hits.append(f"{path.relative_to(root)}:{node.lineno}:旧 claim 模块")
    assert not hits, "\n".join(hits)
    manifest = (root / "src/research_pipeline/capabilities.json").read_text(encoding="utf-8")
    assert not any(symbol in manifest for symbol in retired_symbols)
