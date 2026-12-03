from __future__ import annotations

from datetime import datetime, timezone
import json
import multiprocessing
from pathlib import Path

import pytest

from research_pipeline.research.validation import HoldoutAccessPlan, PersistentHoldoutLedger, ValidationError
from research_pipeline.research.validation.holdout_series import HoldoutSeries, exposed_intervals
from test_research_locked_holdout import _freeze_payload


CLOCK = datetime(2024, 3, 1, tzinfo=timezone.utc)


def declaration(tmp_path):
    return {"series_id": "model-study", "root": str(tmp_path.resolve()),
            "purpose": "同一研究问题的最终泛化评价", "legacy_ledger_roots": []}


def make_plan(series, *, variant="a", start="2024-02-01", end="2024-02-29", frozen=None):
    if frozen is None:
        frozen = series.freeze()
    payload = _freeze_payload()
    payload.update(research_series=series.declaration, parent_research_purpose=series.purpose_identity,
                   exposed_intervals=exposed_intervals(frozen), data_snapshot=f"data-{variant}")
    payload["holdout_split"] = {"split_id": variant, "start": start, "end": end,
                                 "sample_ids": [f"{variant}-1", f"{variant}-2"]}
    payload["aliases"] = {"run": variant, "package": variant, "family": variant}
    payload["random_protocol"]["seed"] = ord(variant[0])
    plan, frozen, _, _ = series.freeze_plan(freeze_payload=payload, actor="researcher", reason="final", unlock_at=CLOCK)
    return plan, frozen


def prepare(series, plan):
    ledger = PersistentHoldoutLedger(series.ledger_root / plan.holdout_identity_hash, plan)
    prepared = series.prepare(ledger, prepared_at=CLOCK, preflight=lambda: {"schema": "no-target-values"})
    return ledger, prepared


def open_plan(series, plan, frozen):
    ledger, prepared = prepare(series, plan)
    opened = series.open(ledger, frozen_ledgers=frozen, opening_id="final",
                         token_hash=plan.token_hash, actor=plan.actor, reason=plan.reason,
                         fixed_clock=CLOCK, prepared_hash=prepared["prepared_hash"])
    return ledger, opened


@pytest.mark.parametrize("status", ["opened", "committed", "consumed_failed"])
def test_series_rejects_overlapping_variant_after_open(tmp_path, status):
    series = HoldoutSeries(declaration(tmp_path))
    plan, frozen = make_plan(series)
    ledger, opened = open_plan(series, plan, frozen)
    if status != "opened":
        series.finish(ledger, opened_hash=opened["opened_hash"], status=status,
                      result_hash="result", reason="失败" if status == "consumed_failed" else None)
    with pytest.raises(ValidationError, match="已暴露区间重叠"):
        make_plan(series, variant="b", start="2024-02-29", end="2024-03-20")
    assert len(series.freeze()) == 1
    evidence = json.loads((ledger.root / "series.json").read_text(encoding="utf-8"))
    assert evidence["opening_ledgers"] == []
    assert evidence["declaration"] == series.declaration


def test_series_allows_disjoint_future_interval_and_seals_actual_exposure(tmp_path):
    series = HoldoutSeries(declaration(tmp_path))
    plan, frozen = make_plan(series)
    old, _ = open_plan(series, plan, frozen)
    next_plan, next_frozen = make_plan(series, variant="b", start="2024-03-01", end="2024-03-31")
    new, _ = open_plan(series, next_plan, next_frozen)
    evidence = json.loads((new.root / "series.json").read_text(encoding="utf-8"))
    assert [item["ledger_ref"] for item in evidence["opening_ledgers"]] == [str(old.root)]
    assert evidence["frozen_ledgers"] == evidence["opening_ledgers"]
    assert next_plan.freeze_payload["exposed_intervals"][0]["end"] == "2024-02-29"


def test_series_prepared_does_not_expose_and_open_rechecks_new_exposure(tmp_path):
    series = HoldoutSeries(declaration(tmp_path))
    first, first_frozen = make_plan(series)
    second, second_frozen = make_plan(series, variant="b")
    prepare(series, first)
    assert series.freeze() == []
    open_plan(series, second, second_frozen)
    with pytest.raises(ValidationError, match="已暴露区间重叠"):
        open_plan(series, first, first_frozen)


def test_series_imports_old_ledger_without_changing_it(tmp_path):
    legacy = tmp_path / "legacy"
    payload = _freeze_payload()
    plan = HoldoutAccessPlan.build(freeze_payload=payload, actor="old", reason="final", unlock_at=CLOCK)
    ledger = PersistentHoldoutLedger(legacy / "old-ledger", plan)
    prepared = ledger.prepare(prepared_at=CLOCK, preflight=lambda: {"schema": "labels"})
    ledger.open(opening_id="old", token_hash=plan.token_hash, actor="old", reason="final",
                fixed_clock=CLOCK, prepared_hash=prepared["prepared_hash"])
    before = {p.relative_to(legacy): p.read_bytes() for p in legacy.rglob("*") if p.is_file()}
    desc = {**declaration(tmp_path / "series"), "legacy_ledger_roots": [str(legacy.resolve())]}
    series = HoldoutSeries(desc)
    with pytest.raises(ValidationError, match="已暴露区间重叠"):
        make_plan(series)
    assert before == {p.relative_to(legacy): p.read_bytes() for p in legacy.rglob("*") if p.is_file()}
    with pytest.raises(ValidationError, match="登记与当前声明不一致"):
        HoldoutSeries({**desc, "legacy_ledger_roots": []}).freeze()


def test_series_rejects_changed_prior_chain_and_missing_old_root(tmp_path):
    series = HoldoutSeries(declaration(tmp_path))
    plan, frozen = make_plan(series)
    old, _ = open_plan(series, plan, frozen)
    future, frozen = make_plan(series, variant="b", start="2024-03-01", end="2024-03-31")
    opened = json.loads((old.root / "opened.json").read_text(encoding="utf-8"))
    opened["reason"] = "changed"
    (old.root / "opened.json").write_text(json.dumps(opened), encoding="utf-8")
    with pytest.raises(ValidationError):
        open_plan(series, future, frozen)
    with pytest.raises(ValidationError, match="旧账本根不存在"):
        HoldoutSeries({**declaration(tmp_path / "other"), "legacy_ledger_roots": [str(tmp_path / "missing")]}).freeze()


def _concurrent_open(desc, variant, barrier, queue):
    try:
        series = HoldoutSeries(desc)
        plan, frozen = make_plan(series, variant=variant)
        ledger, prepared = prepare(series, plan)
        barrier.wait(timeout=20)
        series.open(ledger, frozen_ledgers=frozen, opening_id=variant,
                    token_hash=plan.token_hash, actor=plan.actor, reason=plan.reason,
                    fixed_clock=CLOCK, prepared_hash=prepared["prepared_hash"])
        (ledger.root / "target-read.txt").write_text("已读取", encoding="utf-8")
        queue.put("opened")
    except ValidationError:
        queue.put("rejected")
    except Exception as exc:
        queue.put(type(exc).__name__ + ":" + str(exc))


def test_series_serializes_different_processes_before_target_read(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    barrier, queue = ctx.Barrier(2), ctx.Queue()
    children = [ctx.Process(target=_concurrent_open, args=(declaration(tmp_path), variant, barrier, queue))
                for variant in ("a", "b")]
    for child in children:
        child.start()
    results = [queue.get(timeout=40) for _ in children]
    for child in children:
        child.join(timeout=10)
        assert child.exitcode == 0
    assert sorted(results) == ["opened", "rejected"]
    assert len(list(Path(tmp_path).rglob("target-read.txt"))) == 1


def test_series_parameters_and_implementation_identity_are_frozen(tmp_path):
    from research_pipeline.platform import canonical_json
    from research_pipeline.research.validation.holdout_series import series_from_parameters
    from research_pipeline.runtime.operator_definitions import build_mainline_operator_manifest

    with pytest.raises(ValidationError, match="research_series_json"):
        series_from_parameters({})
    with pytest.raises(ValidationError, match="绝对目录"):
        HoldoutSeries({**declaration(tmp_path), "root": "relative"})
    series = series_from_parameters({"research_series_json": canonical_json(declaration(tmp_path))})
    plan, _ = make_plan(series)
    assert plan.freeze_payload["research_series"] == series.declaration
    definition = build_mainline_operator_manifest().require_operator("research.model.locked-holdout", "2.0.0")
    assert "research_pipeline.research.validation.holdout_series" in definition.implementation_ref.dependency_modules
    assert "research_pipeline.platform.file_lock" in definition.implementation_ref.dependency_modules


def test_series_resume_keeps_original_frozen_plan_after_new_disjoint_open(tmp_path):
    series = HoldoutSeries(declaration(tmp_path))
    first, first_frozen = make_plan(series)
    original_hash = first.plan_hash
    original_path = series.ledger_root / first.holdout_identity_hash / "plan.json"
    original_bytes = original_path.read_bytes()
    second, second_frozen = make_plan(series, variant="b", start="2024-03-01", end="2024-03-31")
    other, _ = open_plan(series, second, second_frozen)
    resumed, frozen, ledger, status = series.freeze_plan(freeze_payload=first.freeze_payload,
        actor=first.actor, reason=first.reason, unlock_at=first.unlock_at)
    assert resumed.plan_hash == original_hash
    assert frozen == first_frozen == []
    assert status["status"] == "frozen"
    assert original_path.read_bytes() == original_bytes
    open_plan(series, resumed, frozen)
    evidence = json.loads((ledger.root / "series.json").read_text(encoding="utf-8"))
    assert evidence["frozen_ledgers"] == []
    assert [row["ledger_ref"] for row in evidence["opening_ledgers"]] == [str(other.root)]


def test_series_resume_keeps_plan_but_rejects_new_overlapping_open(tmp_path):
    series = HoldoutSeries(declaration(tmp_path))
    first, _ = make_plan(series)
    second, second_frozen = make_plan(series, variant="b")
    open_plan(series, second, second_frozen)
    resumed, frozen, _, _ = series.freeze_plan(freeze_payload=first.freeze_payload,
        actor=first.actor, reason=first.reason, unlock_at=first.unlock_at)
    assert resumed.plan_hash == first.plan_hash
    with pytest.raises(ValidationError, match="已暴露区间重叠"):
        open_plan(series, resumed, frozen)


@pytest.mark.parametrize("with_series", [True, False])
def test_result_assembler_requires_series_evidence_for_new_plan(with_series):
    from types import SimpleNamespace
    from research_pipeline.platform import canonical_json
    from research_pipeline.results.assembler import ResultAssembler
    from research_pipeline.results.errors import ResultContractError

    artifact = "a" * 64
    files = {"holdout-ledger/" + name + ".json": "b" * 64
             for name in ("plan", "prepared", "opened", "terminal")}
    if with_series:
        files["holdout-ledger/series.json"] = "c" * 64
    commit = SimpleNamespace(semantic_hash=artifact, files=files)
    table = SimpleNamespace(artifact_key=artifact, artifact_type="research.model-locked-holdout.v2", schema_id="holdout")
    external = SimpleNamespace(read_bytes=lambda *_: canonical_json({"freeze_payload": {"research_series": {}}}).encode())
    kwargs = dict(result_spec=SimpleNamespace(tables=()), commits={artifact: commit}, external=external,
                  tables=(table,), include_model_ledger=True)
    if with_series:
        observed = ResultAssembler._support_files(**kwargs)
        assert {item.source_path for item in observed} == {
            "holdout-ledger/" + name + ".json" for name in ("plan", "prepared", "opened", "terminal", "series")}
    else:
        with pytest.raises(ResultContractError, match="完整 holdout 账本"):
            ResultAssembler._support_files(**kwargs)
