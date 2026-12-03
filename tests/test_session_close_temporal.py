"""当前冻结期货日历的开盘、下一会话可见性与计划恢复。"""
from dataclasses import replace
from datetime import date, datetime
import pytest
from research_pipeline.catalog import compile_catalog, PolicyContract, DriftAttestation
from synthetic_catalog_fixture import load_synthetic_declarative_catalog as load_default_declarative_catalog
from research_pipeline.data_plane import QueryIR, QueryBudget, QueryPurpose, DateRangeV1, UniverseSelection, SortKey, admit_query, QueryCatalogUnapprovedError, QueryIRInvalidError
from research_pipeline.data_plane.admitted_plan_codec import admitted_plan_from_dict
from test_lean_futures_inputs import futures_scope

@pytest.fixture
def current_catalog(tmp_path):
    source=load_default_declarative_catalog()
    return compile_catalog(baseline=source.baseline,expected_baseline_hash=source.baseline.content_hash,
        manifest=source.manifest,contracts=source.contracts,decisions=source.decisions,release_root=tmp_path/"catalog")

def admit(catalog,calendar,kind="daily",code="AG2406.XSGE"):
    dataset,version,fields = {
      "daily":("cn_futures.daily_bar",2,("fld_futures_daily_date","fld_futures_daily_code","fld_futures_daily_close")),
      "settlement":("cn_futures.settlement",1,("fld_futures_settlement_date","fld_futures_settlement_code","fld_futures_settlement_price")),
      "open":("cn_futures.session_open_state",2,("fld_futures_open_date","fld_futures_open_code","fld_futures_open_open"))}[kind]
    query=QueryIR(dataset,version,fields,QueryPurpose.FEATURE,DateRangeV1(date(2024,1,3),date(2024,1,4)),
        UniverseSelection((code,)),(),(SortKey(fields[0]),SortKey(fields[1])),QueryBudget(100,1000000),adjustment="unadjusted",as_of="2024-01-04")
    binding=next(b for b in catalog.bindings.values() if b["dataset_id"]==dataset)
    drift=PolicyContract(**dict(catalog.policies[binding["drift_policy_id"]]))
    att=DriftAttestation(catalog.catalog_hash,binding["binding_id"],binding["source_profile"],binding["environment"],
        binding["expected_schema_revision"],binding["expected_schema_revision"],drift.content_hash,True)
    return admit_query(query,catalog=catalog,binding=binding,attestation=att,session_calendar=calendar)

@pytest.mark.parametrize("kind",["daily","settlement"])
@pytest.mark.parametrize("code,at",[("AG2406.XSGE","2024-01-03T21:00:00+08:00"),("IF2401.CCFX","2024-01-04T09:30:00+08:00")])
def test_next_session_visibility_from_frozen_calendar(current_catalog,kind,code,at):
    scope=futures_scope()
    plan=admit(current_catalog,scope.calendar,kind,code)
    selection=plan.session_close_binding
    assert selection.calendar_bundle is not None
    assert selection.completion_time(code,date(2024,1,3))==datetime.fromisoformat(at)
    from datetime import timedelta
    assert not selection.is_visible(instrument_id=code,session_date=date(2024,1,3),consumer_time=datetime.fromisoformat(at)-timedelta(microseconds=1))
    assert selection.is_visible(instrument_id=code,session_date=date(2024,1,3),consumer_time=datetime.fromisoformat(at))
    assert admitted_plan_from_dict(plan.to_dict())==plan

@pytest.mark.parametrize("code,at",[("AG2406.XSGE","2024-01-02T21:00:00+08:00"),("IF2401.CCFX","2024-01-03T09:30:00+08:00")])
def test_open_state_uses_actual_contract_session(current_catalog,code,at):
    plan=admit(current_catalog,futures_scope().calendar,"open",code)
    assert plan.session_close_binding.completion_time(code,date(2024,1,3))==datetime.fromisoformat(at)
    from research_pipeline.packages.project_causal_admission import _validate_catalog_date_rule
    assert plan.temporal_selection.visibility_filter is None
    _validate_catalog_date_rule(plan,{"rule":"session_open","timezone":"Asia/Shanghai"},current_catalog)

def test_current_policy_requires_frozen_calendar(current_catalog):
    with pytest.raises(QueryCatalogUnapprovedError,match="日历"):
        admit(current_catalog,None)

def test_selection_rejects_unfrozen_or_changed_calendar_facts(current_catalog):
    plan=admit(current_catalog,futures_scope().calendar)
    selection=plan.session_close_binding
    with pytest.raises(QueryIRInvalidError):replace(selection,calendar_bundle=None)
    with pytest.raises(QueryIRInvalidError):replace(selection,bundle_hash="f"*64)
    with pytest.raises(QueryIRInvalidError):replace(selection,facts=(replace(selection.facts[0],completed_at=datetime.fromisoformat("2024-01-03T15:00:00+08:00")),*selection.facts[1:]))
