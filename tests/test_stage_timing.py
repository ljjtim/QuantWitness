"""开发剖面的互斥计时、缓存身份和向量来源等价性。"""
import json
from time import perf_counter_ns

import numpy as np
import pandas as pd
import pytest

from research_pipeline.platform import stage_timing as timing
from research_pipeline.research.modeling import inputs
from research_pipeline.runtime.identity import environment_fingerprint
from test_model_vector_features import fixture
from test_runtime_checkpoint import CheckpointStore, RuntimeIntegrityError, _commit, _expectation


def old_lineage(values):
    return values.map(lambda value: inputs.typed_canonical_hash([str(value)])).to_numpy()


@pytest.mark.parametrize("values", [
    pd.Series(["b", "a", "b", "c", "a"], index=[3, 1, 0, 4, 2]),
    pd.Series(["z", "x", "y"]),
    pd.Series([None, np.nan, pd.NA, pd.NaT, "None", "<NA>", 1, "1"], dtype=object),
    pd.Series(["b", pd.NA, "a", "a"], dtype="string"),
    pd.Series(["x", None, "y", "x"], dtype="category"),
    pd.Series([], dtype=object),
])
def test_lineage_identical(values, monkeypatch):
    expected = old_lineage(values)
    calls = []
    original = inputs.typed_canonical_hash

    def observe(payload):
        calls.append(payload[0])
        return original(payload)

    monkeypatch.setattr(inputs, "typed_canonical_hash", observe)
    actual = inputs._vector_lineage(values)
    assert actual.dtype == expected.dtype
    np.testing.assert_array_equal(actual, expected)
    assert len(calls) == len(set(calls))


def test_vector_values_order_times_and_hashes(monkeypatch):
    _, frame = fixture()
    frame = frame.iloc[[5, 0, 2, 4, 1, 3]].copy()
    frame["lineage_hash"] = [None, "z", pd.NA, "z", np.nan, "b"]
    actual, names = inputs.assemble_daily_feature_context(frame)
    monkeypatch.setattr(inputs, "_vector_lineage", old_lineage)
    expected, original_names = inputs.assemble_daily_feature_context(frame)
    assert names == original_names
    pd.testing.assert_frame_equal(expected, actual, check_exact=True)


def test_parent_wait_and_nested_worker_are_exclusive(tmp_path):
    for pid, spans in {
        1: [(10, 90, "dispatch"), (30, 80, "wait")],
        2: [(25, 70, "worker"), (40, 60, "compute"), (42, 52, "scan")],
    }.items():
        (tmp_path / f"{pid}.jsonl").write_text("".join(
            json.dumps([a, b, name, 1, 123]) + "\n" for a, b, name in spans
        ), encoding="ascii")
    seconds, counts, sizes = timing.summarize(tmp_path, 0, 100)
    assert {k: round(v * 1e9) for k, v in seconds.items()} == {
        "other": 20, "dispatch": 25, "worker": 25, "wait": 10, "compute": 10, "scan": 10,
    }
    assert counts["scan"] == 1 and sizes["scan"] == 123


def test_same_checkpoint_with_and_without_timing(tmp_path, monkeypatch):
    directory = tmp_path / "diagnostics"
    directory.mkdir()
    store = CheckpointStore(tmp_path / "run")
    monkeypatch.delenv("RP_STAGE_TIMING_DIR", raising=False)
    monkeypatch.setattr(timing, "_DIRECTORY", None)
    before = environment_fingerprint()
    assert timing.timed("commit")(_commit) is _commit
    original = _commit(store, attempt_id="first")
    monkeypatch.setenv("RP_STAGE_TIMING_DIR", str(directory))
    monkeypatch.setattr(timing, "_DIRECTORY", str(directory))
    assert environment_fingerprint() == before
    checked = timing.timed("verify")(store.verify)(_expectation())
    assert original.to_dict() == checked.to_dict()
    with pytest.raises(RuntimeIntegrityError, match="当前预期"):
        store.verify(_expectation(input_content_hash="changed"))
    assert len(list(directory.glob("*.jsonl"))) == 1


@pytest.mark.ml
def test_timing_preserves_splits_predictions_and_metrics(tmp_path, monkeypatch):
    from test_qlib_model_integration import _run_daily_chain, synthetic_samples

    samples, _ = synthetic_samples()
    before, after = tmp_path / "off", tmp_path / "on"
    _run_daily_chain(before, samples)
    directory = tmp_path / "profile"
    directory.mkdir()
    monkeypatch.setattr(timing, "_DIRECTORY", str(directory))
    start = perf_counter_ns()
    timing.timed("model")(_run_daily_chain)(after, samples)
    seconds, counts, _ = timing.summarize(directory, start, perf_counter_ns())
    assert counts["model"] == 1 and seconds["model"] > 0
    for folder, name in [
        ("split", "samples"), ("split", "split_audit"), ("predict", "validation_predictions"),
        ("metrics", "fold_metrics"), ("metrics", "candidate_metrics"), ("selection", "test_predictions"),
    ]:
        pd.testing.assert_frame_equal(
            pd.read_parquet(before / folder / name), pd.read_parquet(after / folder / name), check_exact=True,
        )


def test_bucket_observation_preserves_one_shot_paths(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from research_pipeline.research.dataframe_budget import PandasFrameBudget

    path = tmp_path / "0.parquet"
    pq.write_table(pa.table({"x": [1, 2]}), path)
    budget = PandasFrameBudget(1024**2)
    monkeypatch.setattr(timing, "_DIRECTORY", None)
    expected = budget.require_parquet_materialization(iter([path]), label="Feature有界证券分组")
    monkeypatch.setattr(timing, "_DIRECTORY", str(tmp_path))
    start = perf_counter_ns()
    actual = budget.require_parquet_materialization(iter([path]), label="Feature有界证券分组")
    _, counts, sizes = timing.summarize(tmp_path, start, perf_counter_ns())
    assert actual == expected
    assert counts["bucket"] == 1 and sizes["bucket"] == path.stat().st_size


def test_scan_excludes_consumer_and_preserves_failure(tmp_path, monkeypatch):
    import pyarrow as pa

    monkeypatch.setattr(timing, "_DIRECTORY", str(tmp_path))
    batch = pa.record_batch({"x": [1, 2]})

    @timing.timed_scan
    def batches():
        yield batch
        raise ValueError("上游读取失败")

    start = perf_counter_ns()
    source = batches()
    assert next(source) is batch
    with pytest.raises(ValueError, match="上游读取失败"):
        next(source)
    _, counts, sizes = timing.summarize(tmp_path, start, perf_counter_ns())
    assert counts["scan"] == 2 and sizes["scan"] == batch.nbytes
