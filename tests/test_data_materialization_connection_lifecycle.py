from contextlib import contextmanager

import pytest

from research_pipeline.application import grid_data
from research_pipeline.data_plane import DataPlaneExecutionBudget, DataPlaneRequestExecutionError
from test_request_level_recovery import _execute, _plans, _publish_reference


@pytest.mark.parametrize("fail", [False, True])
def test_batch_connection_closes_on_success_and_failure(tmp_path, monkeypatch, fail):
    events = []
    active = set()

    @contextmanager
    def connect(path, *, read_only):
        assert read_only is True
        assert path not in active
        active.add(path)
        events.append(("open", path))
        try:
            yield
        finally:
            active.remove(path)
            events.append(("close", path))

    def materialize(*, plan, artifact_root, data_db, **kwargs):
        assert str(data_db.resolve()) in active
        events.append(("request", plan.request_id))
        if fail and plan.request_id == "request-3":
            raise RuntimeError("request-3")
        return {
            "reference": _publish_reference(artifact_root, plan).to_dict(),
            "database_fingerprint_after": {"size": 100, "mtime_ns": 200},
        }

    monkeypatch.setattr("duckdb.connect", connect)
    monkeypatch.setattr(grid_data, "materialize_dataset_plan", materialize)
    if fail:
        with pytest.raises(DataPlaneRequestExecutionError) as captured:
            _execute(tmp_path, plans=_plans())
        assert captured.value.failure_payload["completed_request_ids"] == [
            "request-1", "request-2",
        ]
    else:
        _execute(tmp_path, plans=_plans())
    assert not active
    assert [kind for kind, _ in events] == ["open", "request", "request", "request", "close"]

    events.clear()
    if fail:
        monkeypatch.setattr(grid_data, "materialize_dataset_plan", lambda **kwargs: {
            "reference": _publish_reference(kwargs["artifact_root"], kwargs["plan"]).to_dict(),
            "database_fingerprint_after": {"size": 100, "mtime_ns": 200},
        })
        _execute(tmp_path, plans=_plans())
        assert [kind for kind, _ in events] == ["open", "close"]
        events.clear()
    _execute(tmp_path, plans=_plans())
    assert events == []


def test_batch_connections_are_lazy_and_shared_by_database_path(tmp_path, monkeypatch):
    plans = _plans()
    plans["request-2"].source_profile = "secondary"
    plans["request-3"].source_profile = "alias"
    primary = (tmp_path / "source.duckdb").resolve()
    secondary = (tmp_path / "secondary.duckdb").resolve()
    events = []
    active = set()

    @contextmanager
    def connect(path, *, read_only):
        assert read_only is True
        assert path not in active
        active.add(path)
        events.append(("open", path))
        try:
            yield
        finally:
            active.remove(path)
            events.append(("close", path))

    def materialize(*, plan, data_db, artifact_root, **kwargs):
        assert str(data_db.resolve()) in active
        assert len(active) == (1 if plan.request_id == "request-1" else 2)
        return {
            "reference": _publish_reference(artifact_root, plan).to_dict(),
            "database_fingerprint_after": {"size": 100, "mtime_ns": 200},
        }

    monkeypatch.setattr("duckdb.connect", connect)
    monkeypatch.setattr(grid_data, "materialize_dataset_plan", materialize)
    grid_data._materialize_or_load_data(
        persist_inputs=True,
        admitted_plans=plans,
        execution_estimates={key: object() for key in plans},
        database=primary,
        source_databases={"source": primary, "secondary": secondary, "alias": primary},
        artifact_root=tmp_path / "artifacts",
        execution_budget=DataPlaneExecutionBudget(256 * 1024**2, 0, 1),
        scratch_root=tmp_path / "scratch",
    )
    assert events == [
        ("open", str(primary)), ("open", str(secondary)),
        ("close", str(secondary)), ("close", str(primary)),
    ]
    assert not active


def test_factor_database_aliases_keep_connections_inside_request_lease(tmp_path, monkeypatch):
    plans = _plans()
    plans["request-2"].factor_publication = object()
    plans["request-2"].source_profile = "factor_alias"
    source = (tmp_path / "source.duckdb").resolve()

    def unexpected_connection(*args, **kwargs):
        raise AssertionError("因子源及其别名不得在请求租约外保活")

    monkeypatch.setattr("duckdb.connect", unexpected_connection)
    monkeypatch.setattr(grid_data, "materialize_dataset_plan", lambda **kwargs: {
        "reference": _publish_reference(kwargs["artifact_root"], kwargs["plan"]).to_dict(),
        "database_fingerprint_after": {"size": 100, "mtime_ns": 200},
    })
    grid_data._materialize_or_load_data(
        persist_inputs=True,
        admitted_plans=plans,
        execution_estimates={key: object() for key in plans},
        database=source,
        source_databases={"source": source, "factor_alias": source},
        artifact_root=tmp_path / "artifacts",
        execution_budget=DataPlaneExecutionBudget(256 * 1024**2, 0, 1),
        scratch_root=tmp_path / "scratch",
    )
