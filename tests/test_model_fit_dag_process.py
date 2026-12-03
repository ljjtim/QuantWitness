"""真实模型 adapter 在 DAG 外层进程中遵守正式进程槽声明。"""
from contextvars import copy_context
import json
import shutil
import time

import psutil
import pytest

from research_pipeline.data_plane.verification_lifecycle import RunScopedArtifactVerification
from research_pipeline.platform import canonical_json
from research_pipeline.runtime import (
    CheckpointPolicy, ExternalArtifactStore, NodeSpec, PartitionSpec,
    ResourceBudget, RetryPolicy, RuntimeNodeValue,
)
from research_pipeline.runtime.adapters.common import ResearchRunEnvironment
from research_pipeline.runtime.dag_parallel import DagUsageSampler, SpawnCall, encode_transport
from research_pipeline.runtime.operator_definitions import build_mainline_operator_manifest
from research_pipeline.runtime.operator_runtime import RuntimeNodeContext
from test_model_fit_parallel import _prepare_split
from test_qlib_model_integration import candidate


pytestmark = pytest.mark.integration


def test_real_lgb_inside_dag_wrapper_uses_two_workers_with_declared_slots(tmp_path):
    pytest.importorskip("qlib")
    pytest.importorskip("lightgbm")
    _, parameters = _prepare_split(tmp_path)
    candidates = [candidate("LGBModel", alpha=1), candidate("LGBModel", alpha=2)]
    candidates[1]["model"]["kwargs"]["num_leaves"] = 7
    parameters["candidate_jsons"] = [canonical_json(item) for item in candidates]
    definition = next(item for item in build_mainline_operator_manifest().definitions
                      if item.name == "research.model.fit")
    profile = definition.operator_spec.resource_profile
    assert profile["process_slots"] == 10
    budget = ResourceBudget(profile["memory_bytes"], profile["cpu_slots"],
                            profile["temp_bytes"], 120)
    node = NodeSpec("fit", definition.implementation_ref.implementation_id,
                    (("splits", "research.model-split-manifest.v2"),),
                    (("models", "research.model-fits.v2"),), budget,
                    RetryPolicy(1, ()), CheckpointPolicy.REQUIRED, PartitionSpec(False),
                    configuration_hash="f" * 64)
    verification = RunScopedArtifactVerification("model-wrapper")
    store = ExternalArtifactStore(tmp_path / "external", verification_session=verification)
    staging = store.prepare()
    shutil.copytree(tmp_path / "split", staging, dirs_exist_ok=True)
    source = store.commit(staging, artifact_name="splits", artifact_type="research.model-split-manifest.v2")
    work = tmp_path / "work"
    work.mkdir()
    clock = "2026-10-18T00:00:00+00:00"
    environment = ResearchRunEnvironment(
        plan_root=tmp_path, manifest={}, admitted_plans={}, database=None,
        source_databases={}, minute_data_root=None, holdout_ledger_anchor=tmp_path,
        node_parameters={"fit": parameters}, semantics=None, fixed_clock=clock,
        root_seed=7, workers=2, resource_timeout_seconds=None,
        strategy_spec_hashes={},
    )
    context = RuntimeNodeContext(node, {"splits": RuntimeNodeValue.external(source)}, work,
        store, 7, clock, budget, None, None, time.monotonic() + 120,
        process_slots=profile["process_slots"], parallel_workers=2)
    sampler = DagUsageSampler(work)
    adapter = definition.runtime_adapter_ref
    call = SpawnCall(adapter.module_name, adapter.symbol_name, context, encode_transport(environment),
                     "model-wrapper", "attempt-1", store,
                     verification, sampler)
    running = call.start(psutil.Process().cpu_affinity()[:2])
    completed = False
    try:
        while True:
            outcome = running.poll(copy_context())
            if outcome is not None:
                completed = True
                break
            time.sleep(0.02)
    finally:
        if not completed:
            running.stop()
    assert outcome[0] == "result", outcome
    report = json.loads((work / "model-fit-execution.json").read_text(encoding="utf-8"))
    assert report["actual_workers"] == 2 and report["status"] == "succeeded"
    assert sampler.max_processes <= profile["process_slots"]
    assert sampler.peak_rss_bytes <= budget.memory_bytes
    result = outcome[1].values["models"]
    commit = store.verify(result.external_commit.semantic_hash)
    assert commit == result.external_commit
    output = store.objects_root / commit.semantic_hash
    assert not (output / "model-fit-execution.json").exists()
    assert not any(psutil.pid_exists(pid) for pid in report["worker_pids"])
    assert not list(tmp_path.rglob("*.db")) and not list(tmp_path.rglob("*.sqlite"))
