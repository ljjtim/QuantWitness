"""项目扩展实际交付轨迹与核心时间事实。"""

from __future__ import annotations

from research_pipeline.platform.stage_timing import timed_scan
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import date
from functools import lru_cache
from types import MappingProxyType

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc

from research_pipeline.platform.causal_time import (
    CausalTimeContractError,
    validate_batch_time_facts,
)
from research_pipeline.platform.project_causal_contract import (
    CausalPlan, CausalSource, CausalWorkItem, _names, _time,
)


class CausalReadTrace:
    """仅核心持有；按源与分区聚合已交付行和继承状态的保守依赖。"""

    def __init__(self, plan: CausalPlan, item: CausalWorkItem, inherited_lineage: Sequence[Mapping] = (),
                 source_partition_identities: Mapping[str, Mapping[str, Sequence[str]]] | None = None):
        self.plan = plan
        self.item = item
        self._identities = {
            port: {partition: tuple(source_partition_identities[port][partition])
                   if source_partition_identities is not None else (partition,)
                   for partition in partitions}
            for port, partitions in item.source_partitions.items()
        }
        self._facts: dict[tuple[str, str], dict] = {}
        if inherited_lineage and plan.state_scope != "carry":
            raise CausalTimeContractError("independent causal work item 不得继承 state")
        for fact in inherited_lineage:
            if not fact.get("source_partition_ids"):
                raise CausalTimeContractError("继承状态缺少来源内容身份")
            self._merge(dict(fact))

    def _merge(self, fact: dict) -> None:
        source = next((source for source in self.plan.sources if source.port == fact.get("port")), None)
        if source is None or fact.get("request_id") != source.request_id:
            raise CausalTimeContractError("causal state lineage 含未允许来源")
        expected_daily = source.to_dict().get("daily_time")
        if fact.get("daily_time") != expected_daily:
            raise CausalTimeContractError("causal state lineage 日频交易日历或时间规则不一致")
        if fact.get("partition_id") not in self.item.source_partitions[source.port]:
            raise CausalTimeContractError("causal state lineage 含未允许分区")
        identities = self._identities[source.port][fact["partition_id"]]
        if tuple(fact.get("source_partition_ids", identities)) != identities:
            raise CausalTimeContractError("causal state lineage 来源内容身份不匹配")
        columns = _names(fact.get("columns"), "lineage columns")
        if not set(columns) <= set(source.columns):
            raise CausalTimeContractError("causal state lineage 含未允许源列")
        first, last, available = (_time(fact.get(name)) for name in (
            "first_observation_time", "last_observation_time", "available_time",
        ))
        start, end = self.item.bounds(source.port)
        if first < start or last > end or first > last:
            raise CausalTimeContractError("causal state/交付 lineage 超出当前窗口")
        if available < last:
            raise CausalTimeContractError("causal 源可见时间早于实际观测")
        if self.plan.kind == "feature" and (last > self.item.decision_time or available > self.item.decision_time):
            raise CausalTimeContractError("Feature lineage 引用了未来数据")
        if self.plan.kind == "label" and first <= self.item.decision_time:
            raise CausalTimeContractError("Label lineage 必须严格晚于决策")
        delivered_dates = None
        if expected_daily is not None:
            delivered_dates = _names(fact.get("delivered_dates"), "lineage delivered_dates")
            try:
                dates = pd.to_datetime(pd.Series(delivered_dates), errors="raise")
            except (TypeError, ValueError, OverflowError) as exc:
                raise CausalTimeContractError("causal 实际交付日期必须是规范 ISO 日期") from exc
            if (tuple(sorted(delivered_dates)) != delivered_dates
                    or tuple(day.date().isoformat() for day in dates) != delivered_dates
                    or any(day.strftime("%Y-%m") != fact["partition_id"] for day in dates)):
                raise CausalTimeContractError("causal 实际交付日期必须规范、递增且属于来源月份")
            rebuilt_observations, rebuilt_available = daily_source_times(dates, expected_daily)
            if (first != rebuilt_observations.min() or last != rebuilt_observations.max()
                    or available != rebuilt_available.max()):
                raise CausalTimeContractError("causal lineage 时间与实际交付日期不一致")
        key = (source.port, fact["partition_id"])
        previous = self._facts.get(key)
        self._facts[key] = {
            "port": source.port, "request_id": source.request_id,
            "partition_id": fact["partition_id"],
            "source_partition_ids": list(identities),
            "columns": sorted(set(columns) | set(previous["columns"] if previous else ())),
            "first_observation_time": min(first, _time(previous["first_observation_time"])).isoformat() if previous else first.isoformat(),
            "last_observation_time": max(last, _time(previous["last_observation_time"])).isoformat() if previous else last.isoformat(),
            "available_time": max(available, _time(previous["available_time"])).isoformat() if previous else available.isoformat(),
            **({"daily_time": expected_daily,
                "delivered_dates": sorted(set(delivered_dates) | set(previous["delivered_dates"] if previous else ()))}
               if expected_daily is not None else {}),
        }

    def wrap_input(self, port: str, source_iter: Callable) -> RestrictedCausalInput:
        source = next((source for source in self.plan.sources if source.port == port), None)
        if source is None:
            raise CausalTimeContractError("causal input port 未获允许")
        return RestrictedCausalInput(self, source, source_iter)

    def lineage(self) -> tuple[dict, ...]:
        return tuple({**fact, "columns": list(fact["columns"]),
                      "source_partition_ids": list(fact["source_partition_ids"]),
                      **({"delivered_dates": list(fact["delivered_dates"])} if "delivered_dates" in fact else {})}
                     for _, fact in sorted(self._facts.items()))

    def core_time_facts(self) -> pa.Table:
        if not self._facts:
            raise CausalTimeContractError("缺少实际 delivered-row trace 或 inherited state lineage")
        facts = tuple(self._facts.values())
        common = {"decision_time": self.item.decision_time}
        if self.plan.kind == "feature":
            common.update({
                "max_source_observation_time": max(_time(fact["last_observation_time"]) for fact in facts),
                "max_source_available_time": max(_time(fact["available_time"]) for fact in facts),
                "source_partition_ids": sorted({identity for fact in facts for identity in fact["source_partition_ids"]}),
            })
        else:
            common.update({
                "first_actual_observation_time": min(_time(fact["first_observation_time"]) for fact in facts),
                "last_actual_observation_time": max(_time(fact["last_observation_time"]) for fact in facts),
                "available_time": max(_time(fact["available_time"]) for fact in facts),
            })
        validate_batch_time_facts(common, is_feature=self.plan.kind == "feature")
        rows = self.item.key_rows
        if not rows:
            raise CausalTimeContractError("因果时间事实键批不能为空")
        columns = {name: _key_array(values) for name, values in zip(self.plan.key_columns, zip(*rows))}
        if ("observation_session" in columns and pa.types.is_string(columns["observation_session"].type)
                and pc.all(pc.match_substring_regex(columns["observation_session"], r"^\d{4}-\d\d-\d\d$")).as_py()):
            columns["observation_session"] = pc.cast(columns["observation_session"], pa.date32())
        for name, value in common.items():
            if name == "source_partition_ids":
                scalar = pa.scalar(value, type=pa.list_(pa.string()))
            else:
                scalar = pa.scalar(value.value, type=pa.timestamp("ns", tz="UTC"))
            columns[name] = pa.repeat(scalar, len(rows))
        return pa.table(columns)


def _key_array(values):
    # 同列混合 JSON 类型分支保存，避免大整数自动转浮点丢失精度。
    kinds = set(map(type, values))
    if len(kinds) == 1:
        return pa.array(values)
    fields = ((str, pa.string()), (int, pa.int64()), (float, pa.float64()), (bool, pa.bool_()))
    return pa.StructArray.from_arrays(
        [pa.array([v if type(v) is kind else None for v in values], type=dtype)
         for kind, dtype in fields], names=[kind.__name__ for kind, _ in fields],
    )


class RestrictedCausalInput:
    """只暴露冻结的源列和窗口；不提供源路径与任意时间选择器。"""

    def __init__(self, trace: CausalReadTrace, source: CausalSource, source_iter: Callable):
        self.__trace = trace
        self.__source = source
        self.__source_iter = source_iter

    @property
    def port(self) -> str:
        """沿用普通项目输入的端口选择方式，不暴露底层来源路径。"""
        return self.__source.port

    @timed_scan
    def iter_batches(self, *, columns: Sequence[str] | None = None, batch_size: int = 8192,
                     window_start: object = None, window_end: object = None,
                     partition_ids: Sequence[str] | None = None) -> Iterator[pa.RecordBatch]:
        trace, source = self.__trace, self.__source
        selected = _names(source.columns if columns is None else columns, "causal columns")
        if not set(selected) <= set(source.columns):
            raise CausalTimeContractError("causal 请求了未允许源列")
        if type(batch_size) is not int or not 0 < batch_size <= 65_536:
            raise CausalTimeContractError("causal batch_size 必须介于 1 和 65536")
        start, end = trace.item.bounds(source.port)
        if ((window_start is not None and _time(window_start) != start)
                or (window_end is not None and _time(window_end) != end)):
            raise CausalTimeContractError("causal iterator 请求超出冻结窗口")
        partitions = trace.item.source_partitions[source.port]
        if partition_ids is not None:
            requested = _names(partition_ids, "causal partition_ids")
            if not set(requested) <= set(partitions):
                raise CausalTimeContractError("causal iterator 请求未允许分区")
            partitions = requested
        physical_columns = tuple(dict.fromkeys((*selected, source.observation_column, source.available_column)))
        for partition_id, batch in self.__source_iter(columns=physical_columns, partition_ids=partitions, batch_size=batch_size):
            if partition_id not in partitions:
                raise CausalTimeContractError("causal 底层交付了未允许分区")
            if not isinstance(batch, pa.RecordBatch) or batch.num_rows > batch_size:
                raise CausalTimeContractError("causal 底层批次超出资源边界")
            observation_column = batch.column(batch.schema.get_field_index(source.observation_column))
            row_indices = None
            if source.daily_time is not None and pa.types.is_date(observation_column.type):
                # 同一交易日的所有证券共享时间映射，行掩码仍按原次序展开。
                if observation_column.null_count:
                    raise CausalTimeContractError("日频来源必须是无时区的完整日期")
                encoded = pc.dictionary_encode(observation_column)
                dates = pd.Series(encoded.dictionary.to_pandas())
                row_indices = encoded.indices.to_numpy(zero_copy_only=False)
                observations, available = daily_source_times(dates, source.daily_time)
            else:
                time_columns = tuple(dict.fromkeys((source.observation_column, source.available_column)))
                frame = batch.select(time_columns).to_pandas()
                dates = frame[source.observation_column]
                if source.daily_time is None:
                    observations = dates.map(_time)
                    available = frame[source.available_column].map(_time)
                else:
                    observations, available = daily_source_times(dates, source.daily_time)
            in_window = (observations >= start) & (observations <= end)
            if trace.plan.kind == "feature":
                in_window &= available <= trace.item.decision_time
            else:
                in_window &= observations > trace.item.decision_time
            if not in_window.any():
                continue
            if (available[in_window] < observations[in_window]).any():
                raise CausalTimeContractError("causal 源可见时间早于实际观测")
            trace._merge({
                "port": source.port, "request_id": source.request_id, "partition_id": partition_id,
                "columns": list(physical_columns),
                "first_observation_time": observations[in_window].min().isoformat(),
                "last_observation_time": observations[in_window].max().isoformat(),
                "available_time": available[in_window].max().isoformat(),
                **({"daily_time": source.to_dict()["daily_time"],
                    "delivered_dates": sorted({pd.Timestamp(value).date().isoformat()
                                               for value in dates.loc[in_window].drop_duplicates()})}
                   if source.daily_time is not None else {}),
            })
            row_mask = in_window.to_numpy()
            if row_indices is not None:
                row_mask = row_mask[row_indices]
            yield batch.filter(pa.array(row_mask)).select(selected)


@lru_cache(maxsize=8)
def _daily_calendar(sessions: tuple):
    """按不可变日期内容复用日历和后续交易日映射，不缓存逐批时间判断。"""
    from research_pipeline.domain.time import TradingSessionCalendar

    calendar = TradingSessionCalendar.build(sessions)
    return calendar, MappingProxyType(dict(zip(calendar.sessions[:-1], calendar.sessions[1:])))


def daily_source_times(values: pd.Series, binding: Mapping) -> tuple[pd.Series, pd.Series]:
    """保留原始日期，由核心按已准入规则生成观测与可见时点。"""
    from research_pipeline.domain.time import TradingSessionCalendar, TimeContractError

    values_calendar = binding["sessions"]
    if isinstance(values_calendar, (tuple, list)) and all(type(value) in (str, date) for value in values_calendar):
        calendar, following = _daily_calendar(tuple(values_calendar))
    else:
        calendar = TradingSessionCalendar.build(values_calendar)
        following = dict(zip(calendar.sessions[:-1], calendar.sessions[1:]))
    try:
        dates = pd.to_datetime(values, errors="raise")
        if dates.isna().any() or dates.dt.tz is not None or (dates != dates.dt.normalize()).any():
            raise CausalTimeContractError("日频来源必须是无时区的完整日期")
        rule = binding["rule"]
        if rule == "business_effective_date":
            observations = dates.dt.tz_localize(binding["timezone"]).dt.tz_convert("UTC")
            available = observations.copy()
        elif rule == "session_open":
            if not dates.dt.date.isin(calendar.sessions).all():
                raise CausalTimeContractError("开盘日期不在冻结日历中")
            observations = (dates + pd.Timedelta(hours=9, minutes=30)).dt.tz_localize(binding["timezone"]).dt.tz_convert("UTC")
            available = observations.copy()
        elif rule == "next_session_open_following_publication_date":
            session_dates = pd.DatetimeIndex(calendar.sessions)
            indices = session_dates.searchsorted(dates, side="right")
            if (dates < session_dates[0]).any() or (indices >= len(session_dates)).any():
                raise CausalTimeContractError("公告日期超出冻结日历或缺少后续交易日")
            observations = dates.dt.tz_localize(binding["timezone"]).dt.tz_convert("UTC")
            next_dates = pd.Series(session_dates.take(indices), index=dates.index)
            available = (next_dates + pd.Timedelta(hours=9, minutes=30)).dt.tz_localize(binding["timezone"]).dt.tz_convert("UTC")
        elif rule == "next_session_open":
            next_dates = dates.dt.date.map(following)
            if next_dates.isna().any():
                raise CausalTimeContractError("日频日期不在冻结日历中或缺少后续交易日")
            observations = (dates + pd.Timedelta(hours=15)).dt.tz_localize(binding["timezone"]).dt.tz_convert("UTC")
            available = (pd.to_datetime(next_dates) + pd.Timedelta(hours=9, minutes=30)).dt.tz_localize(binding["timezone"]).dt.tz_convert("UTC")
        else:
            raise CausalTimeContractError("未支持的日期 causal 时间规则")
    except (TimeContractError, TypeError, ValueError) as exc:
        if isinstance(exc, CausalTimeContractError):
            raise
        raise CausalTimeContractError("日频来源日期或交易日历无效") from exc
    return observations, available
