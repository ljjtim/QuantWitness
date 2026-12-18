"""显式预测资格保留无Label尾部，不把历史上下文扩成当期候选。"""
import json
import numpy as np
from test_walk_forward_model_mainline import _seal_fixture
import pandas as pd
import pyarrow as pa
import pytest
from research_pipeline.research.modeling.walk_forward import assemble_daily_model_samples
from research_pipeline.research.modeling.prediction_index import validate_prediction_index
from research_pipeline.research.modeling.inputs import ModelMainlineError
from research_pipeline.research.modeling.sequence import build_sequence_windows
from research_pipeline.research.validation.splits import build_explicit_walk_forward, build_walk_forward
from research_pipeline.research.dataframe_budget import PandasFrameBudget
from research_pipeline.runtime import walk_forward_model_execution as runtime
from test_model_wide_copy_equivalence import fixture
from test_research_purged_splits import _samples, _calendar


def index_for(frame):
    index = frame[["entity_id", "observation_session", "observation_time"]].copy()
    index["decision_time"] = index.observation_time
    index["eligibility_available_time"] = index.observation_time
    index["horizon_sessions"] = 1
    index["lineage_hash"] = "historical-membership"
    return index


@pytest.mark.parametrize("missing", ["absent", "null"])
def test_missing_label_tail_does_not_change_authorized_prediction_features(missing):
    frame, labels, dates = fixture()
    index = index_for(frame)
    # B有完整context，但当期尚未入池，不能因left join进入预测。
    index = index[index.entity_id.eq("A") | index.observation_session.eq(dates[-1].date())]
    original, columns = assemble_daily_model_samples(pd.DataFrame(), labels, horizon_sessions=1,
        _feature_context=(frame, ("x", "y", "z")), allow_missing_target=True, prediction_index=index)
    tail = labels.observation_session.eq(dates[-1].date())
    if missing == "absent": labels = labels.loc[~tail]
    else: labels.loc[tail,"forward_return"] = np.nan
    actual, _ = assemble_daily_model_samples(pd.DataFrame(), labels, horizon_sessions=1,
        _feature_context=(frame, columns), allow_missing_target=True, prediction_index=index)
    assert actual.sample_id.tolist() == original.sample_id.tolist()
    pd.testing.assert_frame_equal(actual[list(columns)], original[list(columns)])
    assert actual.loc[actual.observation_session.eq(dates[-1].date()),"target"].isna().all()
    assert not ((actual.entity_id == "B") & (actual.observation_session < dates[-1].date())).any()
    targets = actual[["entity_id", "observation_session", "decision_time", "sample_id"]]
    windows = build_sequence_windows(pd.DataFrame(), targets, calendar_sessions=dates.date,
        feature_columns=columns, step_len=3, _feature_context=(frame, columns))
    assert set(actual[actual.observation_session.eq(dates[-1].date())].sample_id) <= set(windows.members.sample_id)
    assert not any(x.startswith("B:") and str(dates[-1].date()) not in x for x in windows.targets.sample_id)


@pytest.mark.parametrize("invalid", ["duplicate", "future", "naive", "observation_mismatch"])
def test_prediction_index_rejects_invalid_facts(invalid):
    frame, labels, _ = fixture(); index=index_for(frame)
    if invalid == "duplicate":index=pd.concat([index,index.iloc[:1]])
    if invalid == "future":index.loc[index.index[0],"eligibility_available_time"] += pd.Timedelta(days=1)
    if invalid == "naive":index["decision_time"]=index.decision_time.dt.tz_localize(None)
    if invalid == "observation_mismatch":index.loc[index.index[0],"observation_time"] -= pd.Timedelta(hours=1)
    with pytest.raises(ModelMainlineError):
        assemble_daily_model_samples(pd.DataFrame(),labels,horizon_sessions=1,
            _feature_context=(frame,("x","y","z")),allow_missing_target=True,prediction_index=index)


def test_fold_declarations_keep_unlabeled_test_range_and_roundtrip():
    calendar=_calendar();samples=_samples()
    predictions=samples.rename(columns={"label_start":"decision_time"})[["sample_id","observation_time","decision_time"]]
    samples=samples.iloc[:16]
    folds=[{"fold_id":"one","train":[calendar[0],calendar[7]],"validation":[calendar[8],calendar[13]],"test":[calendar[14],calendar[20]]}]
    result=build_explicit_walk_forward(samples,calendar=calendar,folds=folds,prediction_samples=predictions)
    assert result.folds[0].test_range == tuple(folds[0]["test"])
    payload=runtime._split_payload(result)
    assert runtime._split_from_payload(payload,result.audit).manifest_hash == result.manifest_hash
    # 整个测试区间没有Label时仍有预测资格；训练验证不放宽。
    empty=build_explicit_walk_forward(samples.iloc[:14],calendar=calendar,folds=folds,prediction_samples=predictions)
    assert empty.folds[0].test_ids == ()
    rolling=build_walk_forward(samples,calendar=calendar[:18],train_sessions=6,validation_sessions=3,
        test_sessions=2,step_sessions=3,embargo_sessions=1,expanding=False,prediction_samples=predictions)
    assert all(fold.test_range is not None for fold in rolling.folds)


def test_prediction_output_null_actual_and_null_time_have_stable_schema():
    frame, labels, dates=fixture();index=index_for(frame)
    labels=labels[labels.observation_session < dates[-1].date()]
    data,_=assemble_daily_model_samples(pd.DataFrame(),labels,horizon_sessions=1,
        _feature_context=(frame,("x","y","z")),allow_missing_target=True,prediction_index=index)
    tail=data[data.observation_session.eq(dates[-1].date())]
    out=runtime._prediction_frame(tail,np.zeros(len(tail)),"fixed","fold","test","model","processor","raw")
    table=pa.Table.from_pandas(out,preserve_index=False)
    assert table["actual"].null_count == len(tail)
    assert table["label_end_time"].null_count == len(tail)
    assert pa.types.is_string(table.schema.field("label_end_time").type)
    assert all(x is None for x in table["label_end_time"].to_pylist())


@pytest.mark.parametrize("unlabeled_fold", [False, True])
def test_full_runtime_split_tail_prediction_range_and_holdout(tmp_path, unlabeled_fold):
    from test_qlib_sequence_runtime import source, BUDGET
    from test_qlib_model_integration import _read
    features, labels, params=source(tmp_path)
    params["evaluation_scope"]="development"
    days=sorted(labels.observation_session.unique());last=days[55]
    index=index_for(features.drop_duplicates(["entity_id","observation_session"]).rename(columns={"available_time":"feature_available_time"}))
    index=index[index.observation_session <= last]
    params["explicit_folds_json"]=json.dumps([{"fold_id":"one","train":[str(days[0]),str(days[29])],
        "validation":[str(days[30]),str(days[39])],"test":[str(days[40]),str(last)]}])
    labels=labels[labels.observation_session < (days[40] if unlabeled_fold else last)]
    runtime._write_artifact(tmp_path/"labels",{"labels":labels},status="ok",extra={"semantics_hash":"3"*64})
    labels.to_parquet(tmp_path/"labels/labels/part-00000.parquet",index=False,row_group_size=1)
    _seal_fixture(tmp_path/"labels/labels/part-00000.parquet")
    runtime._write_artifact(tmp_path/"index",{"prediction_index":index},status="ok",extra={"semantics_hash":"3"*64})
    runtime.execute_model_split_artifact(feature_root=tmp_path/"features",label_root=tmp_path/"labels",prediction_index_root=tmp_path/"index",
        parameters=params,output_root=tmp_path/"split",fixed_clock="2024-06-01T00:00:00Z",max_memory_bytes=BUDGET)
    metadata=runtime._read_artifact_metadata(tmp_path/"split")
    frames=list(runtime._fold_frames(tmp_path/"split","test",PandasFrameBudget(BUDGET),metadata=metadata))
    assert frames[0].observation_session.max() == last
    if unlabeled_fold:assert frames[0].target.isna().all()
    assert frames[0].loc[frames[0].observation_session.eq(last),"target"].isna().all()
    index.loc[index.index[-1],"decision_time"]=pd.Timestamp(params["holdout_start"])
    runtime._write_artifact(tmp_path/"bad-index",{"prediction_index":index},status="ok",extra={"semantics_hash":"3"*64})
    with pytest.raises(ModelMainlineError,match="holdout"):
        runtime.execute_model_split_artifact(feature_root=tmp_path/"features",label_root=tmp_path/"labels",prediction_index_root=tmp_path/"bad-index",
            parameters=params,output_root=tmp_path/"bad-split",fixed_clock="2024-06-01T00:00:00Z",max_memory_bytes=BUDGET)


@pytest.mark.parametrize("unlabeled_test", [False, True])
def test_linear_real_chain_keeps_tail_and_purged_validation_out_of_scores(tmp_path, unlabeled_test):
    pytest.importorskip("qlib")
    from test_qlib_sequence_runtime import source, BUDGET
    from test_qlib_model_integration import _parameters, _read
    features,labels,params=source(tmp_path)
    params.pop("sequence_step_len")
    params["evaluation_scope"]="development"
    days=sorted(labels.observation_session.unique());last=days[55]
    index=index_for(features.drop_duplicates(["entity_id","observation_session"]))
    index=index[index.observation_session<=last]
    params["explicit_folds_json"]=json.dumps([{"fold_id":"one","train":[str(days[0]),str(days[29])],
        "validation":[str(days[30]),str(days[39])],"test":[str(days[40]),str(last)]}])
    labels=labels[labels.observation_session < (days[40] if unlabeled_test else last)].copy()
    runtime._write_artifact(tmp_path/"index",{"prediction_index":index},status="ok",extra={"semantics_hash":"3"*64})
    scores=[];predictions=[]
    for attempt in range(2):
        if attempt:labels.loc[labels.observation_session.eq(days[39]),"forward_return"]=1e12
        runtime._write_artifact(tmp_path/"labels",{"labels":labels},status="ok",extra={"semantics_hash":"3"*64})
        labels.to_parquet(tmp_path/"labels/labels/part-00000.parquet",index=False,row_group_size=1)
        _seal_fixture(tmp_path/"labels/labels/part-00000.parquet")
        root=tmp_path/str(attempt)
        runtime.execute_model_split_artifact(feature_root=tmp_path/"features",label_root=tmp_path/"labels",prediction_index_root=tmp_path/"index",
            parameters=params,output_root=root/"split",fixed_clock="2024-06-01T00:00:00Z",max_memory_bytes=BUDGET)
        p=_parameters(); p["emit_all_test"]=True
        runtime.execute_model_fit_artifact(split_root=root/"split",parameters=p,output_root=root/"fit",root_seed=7,max_memory_bytes=BUDGET)
        runtime.execute_model_predict_artifact(split_root=root/"split",model_root=root/"fit",output_root=root/"predict",max_memory_bytes=BUDGET)
        runtime.execute_model_fold_metrics_artifact(prediction_root=root/"predict",model_root=root/"fit",parameters=p,output_root=root/"metrics",max_memory_bytes=BUDGET)
        runtime.execute_model_selection_artifact(metrics_root=root/"metrics",split_root=root/"split",model_root=root/"fit",parameters=p,output_root=root/"selection",max_memory_bytes=BUDGET)
        scores.append(_read(root/"metrics","fold_metrics"))
        prediction=_read(root/"selection","test_predictions");predictions.append(prediction)
        assert prediction.observation_session.max()==last
        tail=prediction[prediction.observation_session.eq(last)]
        assert tail.actual.isna().all() and tail.evaluation_label.isna().all()
        metrics=_read(root/"selection","test_metrics")
        if unlabeled_test:
            assert metrics.sample_count.eq(0).all()
            assert metrics.neg_mean_squared_error.isna().all()
            assert prediction.prediction.notna().all() and prediction.actual.isna().all()
        validation=_read(root/"predict","validation_predictions")
        assert validation[validation.observation_session.eq(days[39])].evaluation_label.isna().all()
    pd.testing.assert_frame_equal(scores[0],scores[1])
    np.testing.assert_array_equal(predictions[0].prediction,predictions[1].prediction)


def test_linear_locked_holdout_missing_labels_only_loads_after_opened(tmp_path, monkeypatch):
    pytest.importorskip("qlib")
    from test_qlib_sequence_runtime import source, BUDGET
    from test_qlib_model_integration import _parameters, _read, research_series
    from research_pipeline.platform import canonical_json
    features,labels,params=source(tmp_path)
    params.pop("sequence_step_len");params["evaluation_scope"]="final"
    days=sorted(labels.observation_session.unique())
    index=index_for(features.drop_duplicates(["entity_id","observation_session"]))
    params["explicit_folds_json"]=json.dumps([{"fold_id":"one","train":[str(days[0]),str(days[29])],
        "validation":[str(days[30]),str(days[39])],"test":[str(days[40]),str(days[55])]}])
    labels=labels[labels.observation_session < days[60]]
    runtime._write_artifact(tmp_path/"labels",{"labels":labels},status="ok",extra={"semantics_hash":"3"*64})
    labels.to_parquet(tmp_path/"labels/labels/part-00000.parquet",index=False,row_group_size=1)
    _seal_fixture(tmp_path/"labels/labels/part-00000.parquet")
    runtime._write_artifact(tmp_path/"index",{"prediction_index":index},status="ok",extra={"semantics_hash":"3"*64})
    runtime.execute_model_split_artifact(feature_root=tmp_path/"features",label_root=tmp_path/"labels",prediction_index_root=tmp_path/"index",
        parameters=params,output_root=tmp_path/"split",fixed_clock="2024-06-01T00:00:00Z",max_memory_bytes=BUDGET)
    p=_parameters()
    runtime.execute_model_fit_artifact(split_root=tmp_path/"split",parameters=p,output_root=tmp_path/"fit",root_seed=7,max_memory_bytes=BUDGET)
    runtime.execute_model_predict_artifact(split_root=tmp_path/"split",model_root=tmp_path/"fit",output_root=tmp_path/"predict",max_memory_bytes=BUDGET)
    runtime.execute_model_fold_metrics_artifact(prediction_root=tmp_path/"predict",model_root=tmp_path/"fit",parameters=p,output_root=tmp_path/"metrics",max_memory_bytes=BUDGET)
    runtime.execute_model_selection_artifact(metrics_root=tmp_path/"metrics",split_root=tmp_path/"split",model_root=tmp_path/"fit",parameters=p,output_root=tmp_path/"selection",max_memory_bytes=BUDGET)
    p.update(package_hash="4"*64,implementation_hash="5"*64,holdout_actor="test",holdout_reason="无成熟标签推理",
        research_series_json=canonical_json(research_series(tmp_path)),holdout_unlock_at="2024-06-01T00:00:00Z",fixed_clock="2024-06-02T00:00:00Z")
    loader=runtime._load_table
    def checked(root,name,**kwargs):
        if name in {"locked_prediction_index", "labels"}:
            assert list((tmp_path/"test-model/ledgers").rglob("opened.json"))
        return loader(root,name,**kwargs)
    monkeypatch.setattr(runtime,"_load_table",checked)
    runtime.execute_model_locked_holdout_artifact(split_root=tmp_path/"split",selection_root=tmp_path/"selection",
        feature_root=tmp_path/"features",label_root=tmp_path/"labels",parameters=p,
        output_root=tmp_path/"holdout",ledger_root=tmp_path/"test-model/ledgers",root_seed=7,max_memory_bytes=BUDGET)
    prediction=_read(tmp_path/"holdout","holdout_predictions")
    assert len(prediction)==30 and prediction.prediction.notna().all()
    assert prediction.actual.isna().all() and prediction.evaluation_label.isna().all()
    receipt=_read(tmp_path/"holdout","holdout_receipt")
    assert receipt.sample_count.iloc[0]==0 and receipt.metric.isna().all()
    assert list((tmp_path/"test-model/ledgers").rglob("opened.json"))
    assert list((tmp_path/"test-model/ledgers").rglob("terminal.json"))


def test_final_sequence_uses_locked_index_endpoints_without_labels(tmp_path):
    from test_qlib_sequence_runtime import source, BUDGET
    from test_qlib_model_integration import _read
    features,labels,params=source(tmp_path)
    params["evaluation_scope"]="final"
    days=sorted(labels.observation_session.unique())
    index=index_for(features.drop_duplicates(["entity_id","observation_session"]))
    labels=labels[labels.observation_session<days[60]]
    runtime._write_artifact(tmp_path/"labels",{"labels":labels},status="ok",extra={"semantics_hash":"3"*64})
    labels.to_parquet(tmp_path/"labels/labels/part-00000.parquet",index=False,row_group_size=1)
    _seal_fixture(tmp_path/"labels/labels/part-00000.parquet")
    runtime._write_artifact(tmp_path/"index",{"prediction_index":index},status="ok",extra={"semantics_hash":"3"*64})
    runtime.execute_model_split_artifact(feature_root=tmp_path/"features",label_root=tmp_path/"labels",prediction_index_root=tmp_path/"index",
        parameters=params,output_root=tmp_path/"split",fixed_clock="2024-06-01T00:00:00Z",max_memory_bytes=BUDGET)
    holdout=_read(tmp_path/"split","holdout_index")
    targets=_read(tmp_path/"split","sequence_targets")
    assert len(holdout)==30 and set(holdout.sample_id)<=set(targets.sample_id)
    predictions=_read(tmp_path/"split","prediction_samples")
    assert set(holdout.sample_id).isdisjoint(predictions.sample_id)


@pytest.mark.parametrize("scope", ["development", "final"])
def test_full_index_fixed_clock_rejects_future_locked_qualification(tmp_path, scope):
    from test_qlib_sequence_runtime import source, BUDGET
    features, labels, params=source(tmp_path)
    params["evaluation_scope"]=scope
    index=index_for(features.drop_duplicates(["entity_id","observation_session"]))
    index.loc[index.index[-1],"decision_time"]=pd.Timestamp("2025-01-01T00:00:00Z")
    index.loc[index.index[-1],"eligibility_available_time"]=pd.Timestamp("2025-01-01T00:00:00Z")
    runtime._write_artifact(tmp_path/"index",{"prediction_index":index},status="ok",extra={"semantics_hash":"3"*64})
    with pytest.raises(ModelMainlineError,match="固定时钟"):
        runtime.execute_model_split_artifact(feature_root=tmp_path/"features",label_root=tmp_path/"labels",prediction_index_root=tmp_path/"index",
            parameters=params,output_root=tmp_path/"split",fixed_clock="2024-06-01T00:00:00Z",max_memory_bytes=BUDGET)



def test_prediction_outputs_share_order_and_exact_iso_timestamps():
    from research_pipeline.research.modeling.walk_forward import _prediction_records
    from research_pipeline.runtime.walk_forward_model_execution import _prediction_frame

    instants = pd.DatetimeIndex([
        pd.Timestamp("2025-01-02T01:00:00.000000001Z"),
        pd.Timestamp("2025-04-02T01:00:00.123456Z"),
        pd.Timestamp("2025-01-03T01:00:00Z"),
    ]).tz_convert("Europe/Berlin")
    labels = pd.Series([instants[0], pd.NaT, instants[2]])
    frame = pd.DataFrame({
        "sample_id": ["late", "early", "middle"], "entity_id": ["B", "A", "C"],
        "horizon_sessions": [5, 1, 3], "observation_session": instants.date,
        "observation_time": instants, "feature_available_time": instants,
        "decision_time": instants, "label_start_time": labels,
        "label_end_time": labels, "label_available_time": labels,
        "target": [0.1, float("nan"), -0.2],
    }, index=[0, 2, 1])
    scores = np.array([0.3, 0.5, 0.7])
    records = _prediction_records(frame, scores, "candidate", "fold", "test", "processor", "model")
    formal = _prediction_frame(frame, scores, "candidate", "fold", "test", "model", "processor")
    expected = [value.isoformat() for value in instants]
    assert formal.sample_id.tolist() == ["late", "early", "middle"]
    assert formal.prediction.tolist() == scores.tolist()
    assert formal.decision_time.tolist() == expected
    assert [row["observation_time"] for row in records] == expected
    assert [row["decision_time"] for row in records] == expected
    assert [row["actual"] for row in records] == [0.1, None, -0.2]
    assert records[2]["label_available_time"] is None
    assert pd.isna(formal.label_available_time.iloc[2])
    assert formal.score_semantics.unique().tolist() == ["raw_return_prediction"]

    # 混合偏移量本身是记录的一部分。
    frame["decision_time"] = [instants[0], instants[1].tz_convert("Asia/Shanghai"), instants[2]]
    assert _prediction_frame(frame, scores, "candidate", "fold", "test", "model", "processor").decision_time.tolist() == [
        value.isoformat() for value in frame.decision_time
    ]
