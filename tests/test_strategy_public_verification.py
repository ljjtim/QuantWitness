"""项目策略的公共报告直接消费正式 LEAN Result。"""
import json
import os
from pathlib import Path
import subprocess
import sys

from research_pipeline.platform.lean_contract import LEAN_SCHEMA_IDS
from research_pipeline.results import ResultStore, load_result_context
from test_lean_financial_oracle import lean_case, _publish_lean_result


def _public_cli(arguments):
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
    completed = subprocess.run([sys.executable, "-B", "-m", "research_pipeline", *arguments],
        env=environment, capture_output=True, text=True, encoding="utf-8", timeout=60)
    assert completed.stdout, completed.stderr
    return completed.returncode, json.loads(completed.stdout)


def test_strategy_public_report_from_self_contained_result(tmp_path, lean_case):
    bundle, directory, store = _publish_lean_result(tmp_path, lean_case)
    assert not (tmp_path / "run").exists()
    snapshot = ResultStore(store, create=False).open_snapshot(directory)
    assert {table.schema_id for table in bundle.tables} >= set(LEAN_SCHEMA_IDS.values())
    assert snapshot.read_table(LEAN_SCHEMA_IDS["orders"]).num_rows == 2
    assert bundle.formal_input_request_ids == ("prices",)
    context = load_result_context(directory, result_store=store)
    assert context.claim_level == "research_observation"
    report = tmp_path / "report.md"
    code, envelope = _public_cli(["report", "--result", str(directory),
        "--result-store", str(store), "--output", str(report), "--format", "markdown", "--json"])
    assert code == 0, envelope
    assert envelope["data"]["result_id"] == bundle.result_id
    assert report.is_file() and report.stat().st_size > 0
