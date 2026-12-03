from __future__ import annotations

import pandas as pd
import pyarrow as pa
import pytest

from research_pipeline.research.dataframe_budget import (
    PandasFrameBudget,
    PandasFrameBudgetError,
    pandas_frame_bytes,
)


def _batches() -> tuple[pa.RecordBatch, ...]:
    table = pa.table(
        {
            "entity": ["a", "bb", "ccc", "dddd"],
            "value": [1.0, 2.0, 3.0, 4.0],
        }
    )
    return tuple(table.to_batches(max_chunksize=2))


def test_arrow_batches_are_collected_in_order_with_actual_byte_accounting() -> None:
    budget = PandasFrameBudget(1_000_000)

    frame = budget.collect_arrow_batches(_batches(), label="测试矩阵")

    assert frame.to_dict("records") == [
        {"entity": "a", "value": 1.0},
        {"entity": "bb", "value": 2.0},
        {"entity": "ccc", "value": 3.0},
        {"entity": "dddd", "value": 4.0},
    ]
    assert budget.retained_bytes == pandas_frame_bytes(frame)
    assert budget.peak_required_bytes >= budget.retained_bytes


def test_concat_is_rejected_before_pandas_concat_when_workset_exceeds_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    batches = _batches()
    per_frame = pandas_frame_bytes(batches[0].to_pandas())
    max_bytes = max(2 * int(batch.nbytes) for batch in batches) + 2 * per_frame
    called = False

    def forbidden_concat(*args: object, **kwargs: object) -> pd.DataFrame:
        nonlocal called
        called = True
        raise AssertionError("预算拒绝后不应调用 pd.concat")

    monkeypatch.setattr(pd, "concat", forbidden_concat)
    with pytest.raises(PandasFrameBudgetError, match="完整 DataFrame 合并"):
        PandasFrameBudget(max_bytes).collect_arrow_batches(
            batches,
            label="超预算矩阵",
        )
    assert called is False


def test_retained_frames_share_one_node_budget() -> None:
    first = pa.table({"value": [1, 2]}).to_batches()[0]
    second = pa.table({"value": [3, 4]}).to_batches()[0]
    first_frame = first.to_pandas()
    limit = pandas_frame_bytes(first_frame) + 2 * int(second.nbytes)
    budget = PandasFrameBudget(limit)

    loaded = budget.collect_arrow_batches((first,), label="第一个输入")
    with pytest.raises(PandasFrameBudgetError, match="第二个输入"):
        budget.collect_arrow_batches((second,), label="第二个输入")

    budget.release_frame(loaded)
    assert budget.retained_bytes == 0


def test_reserved_generated_frames_are_budgeted_during_concat() -> None:
    first = pd.DataFrame({"value": [1, 2]})
    second = pd.DataFrame({"value": [3, 4]})
    frame_bytes = pandas_frame_bytes(first) + pandas_frame_bytes(second)
    budget = PandasFrameBudget(2 * frame_bytes)
    budget.reserve_frame(first, label="第一块")
    budget.reserve_frame(second, label="第二块")

    result = budget.concat_reserved_frames((first, second), label="生成结果")

    assert result["value"].tolist() == [1, 2, 3, 4]
    assert budget.retained_bytes == pandas_frame_bytes(result)


def test_empty_and_invalid_budgets_fail_closed() -> None:
    with pytest.raises(PandasFrameBudgetError, match="正整数"):
        PandasFrameBudget(0)
    with pytest.raises(PandasFrameBudgetError, match="没有 Arrow 批次"):
        PandasFrameBudget(1_000).collect_arrow_batches((), label="空输入")


def test_shared_object_buffers_are_registered_without_recounting_strings():
    text = '共享字符串' * 1000
    frame = pd.DataFrame({'text': [text] * 1000})
    second = frame.copy()
    shallow = int(frame.memory_usage(index=True, deep=False).sum())
    import sys
    owned = sys.getsizeof(text)
    budget = PandasFrameBudget(owned + 2 * shallow)
    budget.reserve_bytes(owned, label='共享字符串对象')
    first_bytes = budget.reserve_frame(frame, label='首份引用列', deep=False)
    second_bytes = budget.reserve_frame(second, label='第二份引用列', deep=False)
    assert budget.retained_bytes == owned + 2 * shallow
    budget.release_bytes(first_bytes)
    budget.release_bytes(second_bytes)
    budget.release_bytes(owned)
    assert budget.retained_bytes == 0


def test_known_allocation_is_rejected_before_reservation_changes():
    budget = PandasFrameBudget(100)
    budget.reserve_bytes(80, label='已有列缓冲')
    with pytest.raises(PandasFrameBudgetError):
        budget.reserve_bytes(21, label='新增审计缓冲')
    assert budget.retained_bytes == 80
