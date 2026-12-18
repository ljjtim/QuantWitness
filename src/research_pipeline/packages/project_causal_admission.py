"""把项目因果声明绑定到真实图输入与已准入数据时间语义。"""

from __future__ import annotations

from datetime import date, datetime
from typing import Mapping, Protocol
from zoneinfo import ZoneInfo

from research_pipeline.data_plane.admission import (
    AdmittedQueryPlan,
    MINUTE_AVAILABILITY_RULE,
)
from research_pipeline.data_plane.query_ir import (
    InstantRangeV2,
    QueryIR,
    QueryPurpose,
    parse_aware_datetime,
)
from research_pipeline.data_plane.temporal import VisibilityFilter
from research_pipeline.platform.operator_contracts import OperatorGraphRecipe
from research_pipeline.platform.project_causal_contract import (
    parse_causal_plan,
)
from research_pipeline.platform.causal_time import causal_time_key_columns

from .models import ResearchPackageError


class CausalCatalog(Protocol):
    """因果准入只消费已冻结目录的日期政策投影。"""

    catalog_hash: str
    datasets: Mapping[str, Mapping]
    policies: Mapping[str, Mapping]


_CAUSAL_TYPES = {
    "feature": "research.feature-set.v1",
    "label": "research.label.v1",
}
_DATA_PRODUCERS = {"data.columnar.materialize", "data.minute.scan"}


def project_causal_request_ids(parameters: Mapping[str, object]) -> set[str]:
    """只解释已约定的因果声明，不递归猜测任意项目参数。"""
    if "causal_plan" not in parameters:
        return set()
    raw = parameters["causal_plan"]
    plan = parse_causal_plan(raw, allow_pending_schedule=True)
    from research_pipeline.platform.daily_schedule import schedule_requests
    return {source.request_id for source in plan.sources} | schedule_requests(raw.get("daily_schedule", {}))


def validate_project_causal_recipe(
    recipe: OperatorGraphRecipe,
    *,
    request_queries: Mapping[str, QueryIR],
    admission: object,
    fixed_clock: datetime,
) -> None:
    """纯编译只证明图、投影和冻结窗口，不冒充 Catalog 时间角色准入。"""
    nodes = {node.node_id: node for node in recipe.nodes}
    for node in recipe.nodes:
        if "causal_plan" not in node.parameters:
            continue
        raw = node.parameters["causal_plan"]
        parsed = parse_causal_plan(raw, allow_pending_schedule=True)
        from research_pipeline.platform.daily_schedule import schedule_requests
        for request_id in schedule_requests(raw.get("daily_schedule", {})):
            if request_id not in request_queries or request_queries[request_id].purpose is not QueryPurpose.FEATURE:
                raise ResearchPackageError("日频排程的资格与来源键须绑定 FEATURE 请求")
        if causal_time_key_columns(parsed.key_columns, is_feature=parsed.kind == "feature") != parsed.key_columns:
            raise ResearchPackageError("项目 causal_plan 必须使用正式表完整行键")
        plan = parsed.header()
        specification = admission.require_operator(node.operator_id, node.operator_version)
        outputs = {port.port: port.artifact_type for port in specification.output_ports}
        if outputs.get(plan["output_port"]) != _CAUSAL_TYPES[plan["kind"]]:
            raise ResearchPackageError("项目 causal_plan 输出端口与正式因果类型不一致")
        inputs = {binding.input_port: binding for binding in node.inputs}
        sources = {source["port"]: source for source in plan["sources"]}
        if set(inputs) != set(sources):
            raise ResearchPackageError("项目 causal_plan 必须覆盖全部实际输入端口")
        for port, source in sources.items():
            query = request_queries.get(source["request_id"])
            if query is None:
                raise ResearchPackageError("项目 causal_plan 引用未知 request_id")
            if query.purpose is QueryPurpose.AUDIT or (
                plan["kind"] == "feature" and query.purpose is QueryPurpose.LABEL
            ):
                raise ResearchPackageError("项目因果输出不能使用 AUDIT 或把 Label 请求用于 Feature")
            if not set(source["columns"]) <= set(query.field_ids):
                raise ResearchPackageError("项目 causal_plan 源列超出 QueryIR 公开投影")
            if not {source["observation_column"], source["available_column"]} <= set(query.field_ids):
                raise ResearchPackageError("项目 causal_plan 时间列必须在 QueryIR 公开投影中")
            pending = [inputs[port].source_node_id]
            visited: set[str] = set()
            actual_requests: set[str] = set()
            while pending:
                ancestor_id = pending.pop()
                if ancestor_id in visited:
                    continue
                visited.add(ancestor_id)
                ancestor = nodes[ancestor_id]
                ancestor_spec = admission.require_operator(ancestor.operator_id, ancestor.operator_version)
                if plan["kind"] == "feature" and any(
                    output.artifact_type == _CAUSAL_TYPES["label"]
                    for output in ancestor_spec.output_ports
                ):
                    raise ResearchPackageError("项目 Feature 不能具有直接或间接 Label 祖先")
                if ancestor.operator_id == "data.minute.scan":
                    actual_requests.update(ancestor.parameters["request_ids"])
                elif ancestor.operator_id == "data.columnar.materialize":
                    bindings = tuple(
                        binding for binding in ancestor.inputs if binding.input_port == "admission"
                    )
                    if len(bindings) != 1:
                        raise ResearchPackageError("列式物化必须具有唯一平台准入输入")
                    platform_node = nodes[bindings[0].source_node_id]
                    if platform_node.operator_id != "data.catalog.admission":
                        raise ResearchPackageError("列式物化输入不是平台 Catalog admission")
                    actual_requests.update(platform_node.parameters["request_ids"])
                else:
                    pending.extend(binding.source_node_id for binding in ancestor.inputs)
            if source["request_id"] not in actual_requests:
                raise ResearchPackageError("项目 causal_plan request_id 与实际输入图来源不一致")
            # 任意变换的列名不能冒充原始 request 的列语义。
            if nodes[inputs[port].source_node_id].operator_id not in _DATA_PRODUCERS:
                raise ResearchPackageError("项目因果输入必须直接绑定可证明时间列的数据请求工件")
            for item in raw.get("work_items", ()):
                decision = parse_aware_datetime(item["decision_time"], "decision_time")
                bounds = item.get("source_windows", {}).get(port, (item["window_start"], item["window_end"]))
                start = parse_aware_datetime(bounds[0], "window_start")
                end = parse_aware_datetime(bounds[1], "window_end")
                if decision > fixed_clock or end > fixed_clock:
                    raise ResearchPackageError("项目 causal_plan 决策或观测窗口晚于固定时钟")
                _validate_query_window(query, start, end, fixed_clock=fixed_clock,
                                       date_timezone=source.get("daily_time", {}).get("timezone"))
                scope = query.time_range
                if isinstance(scope, InstantRangeV2):
                    first_month = scope.start_at.strftime("%Y-%m")
                    last_month = scope.end_at.strftime("%Y-%m")
                else:
                    first_month = scope.start.strftime("%Y-%m")
                    last_month = scope.end.strftime("%Y-%m")
                for month in item["source_partitions"][port]:
                    try:
                        canonical = datetime.strptime(month, "%Y-%m").strftime("%Y-%m")
                    except ValueError as exc:
                        raise ResearchPackageError("项目 causal_plan 来源分区必须是 YYYY-MM") from exc
                    if month != canonical or month < first_month or month > last_month:
                        raise ResearchPackageError("项目 causal_plan 来源月份超出 QueryIR 范围")


def _validate_query_window(
    query: QueryIR, start: datetime, end: datetime, *, fixed_clock: datetime,
    date_timezone: str | None = None,
) -> None:
    from zoneinfo import ZoneInfo

    local_timezone = ZoneInfo(date_timezone) if date_timezone is not None else fixed_clock.tzinfo
    scope = query.time_range
    if isinstance(scope, InstantRangeV2):
        if start < scope.start_at or end > scope.end_at:
            raise ResearchPackageError("项目 causal_plan 窗口超出 QueryIR 时间范围")
    elif (
        start.astimezone(local_timezone).date() < scope.start
        or end.astimezone(local_timezone).date() > scope.end
    ):
        raise ResearchPackageError("项目 causal_plan 窗口超出 QueryIR 日期范围")


def validate_project_causal_admitted_sources(
    recipe: OperatorGraphRecipe,
    admitted_plans: Mapping[str, AdmittedQueryPlan],
    *,
    catalog: CausalCatalog | None = None,
) -> None:
    """只有已准入的时间角色能够授权正式因果输入。"""
    for node in recipe.nodes:
        if "causal_plan" not in node.parameters:
            continue
        causal = parse_causal_plan(node.parameters["causal_plan"])
        for source_spec in causal.sources:
            source = source_spec.to_dict()
            admitted = admitted_plans.get(source["request_id"])
            if admitted is None:
                raise ResearchPackageError("项目 causal_plan 缺少已准入请求")
            temporal = admitted.temporal_selection
            rule = source.get("daily_time", {}).get("rule")
            publication_date = rule == "next_session_open_following_publication_date"
            factor = admitted.factor_publication is not None
            if factor and (
                rule != "next_session_open" or causal.kind != "feature"
                or admitted.query.purpose is not QueryPurpose.FEATURE
                or not admitted.query.dataset_id.startswith("factor.")
                or temporal.selection_clock.source != "consumer_decision_time"
                or temporal.is_bound or admitted.query.limit is not None or admitted.query.as_of is None
            ):
                raise ResearchPackageError("已发布日频因子仅允许完整的逐决策 Feature 请求")
            if (temporal.revision_selector is not None or temporal.effective_interval_selector is not None
                    or (temporal.requires_consumer_binding and not factor
                        and not (publication_date and causal.kind == "feature"))):
                raise ResearchPackageError("项目因果输入尚不支持需逐决策快照选择的数据请求")
            if source.get("daily_time") is not None:
                _validate_daily_source(source, admitted, catalog=catalog)
                if publication_date and admitted.query.limit is not None:
                    raise ResearchPackageError("公告因果输入必须保留窗口内完整事件，不能声明 QueryIR limit")
                if (publication_date or factor) and temporal.requires_consumer_binding:
                    cutoff = date.fromisoformat(admitted.query.as_of)
                    timezone = ZoneInfo(source["daily_time"]["timezone"])
                    if any(item.decision_time.astimezone(timezone).date() > cutoff for item in causal.work_items):
                        kind = "日频因子" if factor else "公告原始事件"
                        raise ResearchPackageError(f"{kind}的决策日期不能晚于 QueryIR as_of")
                continue
            if admitted.daily_availability_rule is not None or admitted.session_close_binding is not None:
                raise ResearchPackageError("项目因果输入缺少日频或 session-close 核心可见时间列")
            available_column = None
            if temporal.visibility_filter is not None:
                if temporal.visibility_filter.additional_time_fields:
                    raise ResearchPackageError("项目因果输入尚不支持多重可见时间角色")
                available_column = temporal.visibility_filter.available_time_field
            elif admitted.minute_availability_rule == MINUTE_AVAILABILITY_RULE:
                available_column = admitted.event_time_field
            if source["observation_column"] != admitted.event_time_field or source["available_column"] != available_column:
                raise ResearchPackageError("项目 causal_plan 时间列角色与 Catalog 准入事实不一致")
            types = dict(admitted.field_types)
            if any(
                not str(types.get(column, "")).lower().startswith("timestamp")
                for column in (source["observation_column"], source["available_column"])
            ):
                raise ResearchPackageError("项目因果输入时间列必须是已准入 timestamp")


def _validate_daily_source(source: Mapping, admitted: AdmittedQueryPlan, *, catalog: CausalCatalog | None = None) -> None:
    from research_pipeline.domain.time import TradingSessionCalendar

    daily = source["daily_time"]
    temporal = admitted.temporal_selection
    if (admitted.session_close_binding is not None
            or temporal.source_timezone not in (None, daily["timezone"])):
        raise ResearchPackageError("日频 causal 时间规则与 Catalog 准入事实不一致")
    if source["observation_column"] != admitted.event_time_field or source["available_column"] != admitted.event_time_field:
        raise ResearchPackageError("日频 causal 日期列角色与 Catalog 准入事实不一致")
    if not str(dict(admitted.field_types).get(admitted.event_time_field, "")).lower().startswith("date"):
        raise ResearchPackageError("日频 causal 来源必须是已准入 date 列")
    if daily["rule"] == "next_session_open":
        # 发布因子的唯一时态选择是观测日期严格早于消费日期。
        expected = VisibilityFilter(admitted.event_time_field, False) if admitted.factor_publication is not None else None
        if (admitted.daily_availability_policy_ref != "available.daily.v1"
                or admitted.daily_availability_rule != daily["rule"]
                or temporal.visibility_filter != expected):
            raise ResearchPackageError("日频 causal 时间规则与 Catalog 准入事实不一致")
    else:
        _validate_catalog_date_rule(admitted, daily, catalog)
    calendar = TradingSessionCalendar.build(daily["sessions"])
    scope = admitted.query.time_range
    needs_next = daily["rule"] in {"next_session_open", "next_session_open_following_publication_date"}
    if (isinstance(scope, InstantRangeV2) or calendar.sessions[0] > scope.start
            or (calendar.sessions[-1] <= scope.end if needs_next else calendar.sessions[-1] < scope.end)):
        raise ResearchPackageError("日频冻结交易日历必须覆盖请求" + ("及结束后的下一交易日" if needs_next else "日期范围"))


def _validate_catalog_date_rule(admitted: AdmittedQueryPlan, daily: Mapping, catalog: CausalCatalog | None) -> None:
    from research_pipeline.platform import typed_canonical_hash

    if catalog is None or catalog.catalog_hash != admitted.catalog_hash:
        raise ResearchPackageError("日期 causal 规则必须提供与准入请求一致的冻结 Catalog")
    dataset = catalog.datasets.get(admitted.query.dataset_id)
    if (dataset is None or dataset["dataset_version"] != admitted.query.dataset_version
            or dataset["event_time_field"] != admitted.event_time_field):
        raise ResearchPackageError("日期 causal 来源与 Catalog 数据集版本或日期角色不一致")
    policy = catalog.policies.get(dataset["available_time_policy"])
    if (policy is None or policy.get("status") != "approved"
            or policy.get("policy_type") != "availability"
            or typed_canonical_hash(dict(policy)) != admitted.availability_policy_hash):
        raise ResearchPackageError("日期 causal 规则缺少 Catalog 已准入可见性政策")
    rules = policy.get("rules", {})
    temporal = admitted.temporal_selection
    visibility = temporal.visibility_filter
    if (rules.get("available_after") != daily["rule"]
            or rules.get("timezone", "Asia/Shanghai") != daily["timezone"]
            or admitted.daily_availability_policy_ref is not None
            or admitted.daily_availability_rule is not None
            or rules.get("claim_ceiling", "tradable_simulation") != admitted.input_claim_ceiling):
        raise ResearchPackageError("日期 causal 时间规则与 Catalog 准入事实不一致")
    if daily["rule"] == "next_session_open_following_publication_date":
        if (dataset["frequency"] != "event"
                or rules.get("available_time_field") != admitted.event_time_field
                or rules.get("publication_time_granularity") != "date"
                or rules.get("same_publication_day_use") != "reject"
                or visibility is None or visibility.available_time_field != admitted.event_time_field
                or visibility.inclusive or visibility.additional_time_fields):
            raise ResearchPackageError("公告日期必须绑定事件来源、日期粒度及公告当天不可见政策")
        return
    # 上市日等实体属性不表示整条参考记录的观测日，不能据此提前交付记录。
    if dataset["frequency"] != "daily" or admitted.event_time_field not in dataset["primary_key"]:
        raise ResearchPackageError("业务日期必须是逐日记录的日期键；上市日期不能充当整条记录的观测日期")
    if visibility is not None and (visibility.available_time_field != admitted.event_time_field
                                   or not visibility.inclusive or visibility.additional_time_fields):
        raise ResearchPackageError("日期 causal 可见列或日期边界与 Catalog 准入事实不一致")
    frozen_open = temporal.session_close_selection
    calendar_open = (
        frozen_open is not None
        and frozen_open == admitted.session_close_binding
        and frozen_open.calendar_bundle is not None
        and frozen_open.availability_policy_id == dataset["available_time_policy"]
        and frozen_open.availability_policy_hash == admitted.availability_policy_hash
        and frozen_open.session_date_field == admitted.event_time_field
    )
    if daily["rule"] == "session_open" and (
        rules.get("available_time_field") != admitted.event_time_field
        or visibility is None and not calendar_open
    ):
        raise ResearchPackageError("session_open 必须绑定 Catalog 已准入的同日开盘可见日期")
