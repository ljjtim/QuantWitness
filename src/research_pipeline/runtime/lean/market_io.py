"""按已准入范围读取与投影 LEAN 行情和逐日金融输入。"""
from __future__ import annotations

import json
from datetime import date, datetime, time, timedelta
from functools import lru_cache
from itertools import groupby
from pathlib import Path
from time import perf_counter
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.fs as fs
import pyarrow.parquet as pq

from research_pipeline.data_plane import (
    ArtifactResolver,
    DatasetFilter,
    PartitionedDatasetRef,
    PartitionedDatasetResolver,
    build_minute_partitioned_dataset,
)
from research_pipeline.data_plane.direct_sources import DirectReadSession
from research_pipeline.data_plane.verification_lifecycle import (
    RunScopedArtifactVerification,
    activate_artifact_verification,
)
from research_pipeline.domain.minute_request_scope import MinuteRequestCalendar

from ..adapters.common import _environment, _input_external_root
from ..adapters.minute_io import _minute_root, _minute_scan_plan_from_environment

_ZONE = ZoneInfo("Asia/Shanghai")


def lifecycle_inputs(payload, symbols):
    """独立交接已确认的上市末日，不从行情或会话边界推断退市。"""
    from collections.abc import Mapping

    if not isinstance(payload, Mapping) or set(payload) - set(symbols):
        raise ValueError("lifecycle必须按冻结证券代码声明")
    result = {}
    for code, row in payload.items():
        if not isinstance(row, Mapping):
            raise ValueError(f"lifecycle证券记录无效：{code}")
        if row.get("delisted_date") is None:
            continue
        ending = date.fromisoformat(row["delisted_date"])
        available = datetime.fromisoformat(row["available_at"])
        source = row.get("source_ref")
        if available.tzinfo is None or available.utcoffset() is None or not isinstance(source, str) or not source.strip():
            raise ValueError(f"退市日期必须有带时区的可见时间及来源：{code}")
        result[code] = {"delisted_date": ending.isoformat(), "available_at": available.isoformat(),
                        "source_ref": source}
    return result


def terminal_observation_at(market, lifecycle, symbols):
    """全部证券已退市时，保留请求终点的独立账户观察。"""
    finish = getattr(market, "terminal_clock_end", getattr(market, "clock_end", None))
    if finish is None or not market.execution_windows:
        return None
    last = max(datetime.fromisoformat(row["end_at"]) for row in market.execution_windows.values())
    if finish <= last:
        return None
    for code in symbols:
        ending = lifecycle.get(code)
        if ending is None:
            return None
        effective = datetime.combine(date.fromisoformat(ending["delisted_date"]) + timedelta(days=1), time.min, _ZONE)
        if finish < max(effective, datetime.fromisoformat(ending["available_at"])):
            return None
    return finish.isoformat()


def _cash_sessions(scope, symbols, start, end, *, clock_end=None, lifecycle=None, calendar=None):
    members, windows = {}, {}
    endings = _cash_lifecycle_endings(lifecycle)
    until = min(end, max(endings.values())) if set(symbols) <= endings.keys() else end
    if start >= until:
        return members, windows
    if calendar is None:
        calendar = MinuteRequestCalendar(scope.calendar)
    for codes, sessions, ending in _cash_session_groups(calendar, symbols, start, until, endings):
        for session in sessions:
            begin, finish = session.start_at, session.end_at
            if ending is not None:
                if begin >= ending:
                    continue
                finish = min(finish, ending)
            finish = min(finish, clock_end) if clock_end is not None else finish
            if begin > finish:
                continue
            day = session.trading_date
            window = (begin, finish, session.session_open, session.session_close)
            if windows.setdefault(day, window) != window:
                raise ValueError("同一现货账户的执行窗口与冻结会话不一致")
            members.setdefault(day, []).extend(codes)
    members_by_day = {}
    windows_by_day = {}
    for day, (begin, finish, opening, closing) in windows.items():
        key = day.isoformat()
        members_by_day[key] = pa.array(sorted(set(members[day])))
        windows_by_day[key] = {
            "start_at": begin.astimezone(_ZONE).isoformat(), "end_at": finish.astimezone(_ZONE).isoformat(),
            "session_open_at": opening.isoformat(), "session_close_at": closing.isoformat(),
        }
    return members_by_day, windows_by_day


class MinuteMarketSource:
    def __init__(self, context, payload, scope, symbols, lifecycle=None):
        self.scope = scope

        if payload.get("interval_minutes") != 1:
            raise ValueError("LEAN分钟输入仅支持一分钟")
        self.frequency = "1m"
        self.dataset = PartitionedDatasetRef.from_dict(payload["partitioned_dataset"])
        self._lifecycle = lifecycle
        self._symbols = frozenset(symbols)
        self._research_symbols = frozenset(self.dataset.instruments)
        if not self._symbols <= self._research_symbols:
            raise ValueError("分钟行情证券与策略范围不一致")
        self.plan = _minute_scan_plan_from_environment(context, str(payload["request_id"]))
        self._set_sessions(symbols)
        self._reader_memory = min(context.effective_resource_budget.memory_bytes // 3, 2 * 1024**3)
        self._root = _minute_root(context)
        self.source_identity = payload["source_snapshot_hash"]
        self._minute_manifest = None

    def _set_sessions(self, symbols):
        scope = self.scope
        self.futures_calendar = None
        if getattr(self.plan, "asset_class", None) == "cn_future" or any(
                item.instrument.asset_class == "cn_future" and item.instrument.instrument_id in symbols
                for item in scope.calendar.policies):
            from .inputs import FuturesCalendar
            self.futures_calendar = FuturesCalendar(scope.calendar, symbols)
            self.dates = self.futures_calendar.dates_between(self.plan.start_at, self.plan.visible_end)
        else:
            self._request_calendar = MinuteRequestCalendar(scope.calendar)
            self.clock_end = min(self.plan.end_at, self.plan.as_of)
            self.terminal_clock_end = min(self.plan.end_at - timedelta(microseconds=1), self.plan.as_of)
            self._symbols_by_day, self.execution_windows = _cash_sessions(scope, symbols,
                self.plan.start_at, self.plan.visible_end, clock_end=self.clock_end, lifecycle=self._lifecycle,
                calendar=self._request_calendar)
            self.dates = tuple(sorted(self._symbols_by_day))

    def native_minute_manifest(self):

        if self._minute_manifest is None:
            self._minute_manifest = minute_parquet_manifest(self)
        return self._minute_manifest

    def native_minute_calendar_windows(self):
        if self.futures_calendar is None:
            windows = self.execution_windows
            if self._symbols != self._research_symbols:
                _, windows = _cash_sessions(self.scope, self.dataset.instruments,
                    self.plan.start_at, self.plan.visible_end, clock_end=self.clock_end, lifecycle=self._lifecycle,
                    calendar=self._request_calendar)
            return [{"start_at": item["start_at"], "end_at": item["end_at"]} for item in windows.values()]

        points = {(start, end) for _, start, end in _schedule_segment_windows(self.native_minute_manifest()["schedules"])
                  if end > self.plan.start_at and start < self.plan.visible_end}
        return [{"start_at": start.isoformat(), "end_at": end.isoformat()}
                for start, end in sorted(points)]

    @property
    def statistics(self):
        return {}

    def close(self):
        pass


class DailyMarketSource:
    def __init__(self, context, payload, scope, symbols, request_id, open_request_id, lifecycle=None):
        bundle = payload.get("data_bundle", payload)
        raw = bundle.get("references", {}).get(request_id)
        if raw is None:
            raise ValueError("日线输入缺少bars_request_id对应来源")
        plans = _environment(context).admitted_plans
        self.descriptor = dict(root=str((_input_external_root(context, "bars") / "data").resolve()),
            reference=raw, open_reference=bundle["references"][open_request_id],
            plan=plans[request_id].to_dict(), open_plan=plans[open_request_id].to_dict(),
            source_identity=bundle["bundle_hash"])
        self._session = RunScopedArtifactVerification(self.descriptor["root"])
        self._session.direct_reads = DirectReadSession()
        try:
            with activate_artifact_verification(self._session):
                self._setup(self.descriptor, scope, symbols, context.effective_resource_budget.memory_bytes,
                            plans[request_id], plans[open_request_id], lifecycle)
        except BaseException:
            self.close()
            raise

    @classmethod
    def from_frozen(cls, descriptor, scope, symbols, memory, lifecycle):
        from research_pipeline.data_plane.admitted_plan_codec import (
            admitted_plan_from_dict,
        )

        market = cls.__new__(cls)
        market._session = None  # 读取进程的共享实例由 Launcher 关闭。
        market._setup(descriptor, scope, symbols, memory, admitted_plan_from_dict(descriptor["plan"]),
                      admitted_plan_from_dict(descriptor["open_plan"]), lifecycle)
        return market

    def _setup(self, descriptor, scope, symbols, memory, plan, open_plan, lifecycle):
        from .native_data import _resolve_dataset

        self.scope = scope
        self.frequency = "1d"
        self.plan = plan
        if self.plan is None or self.plan.query.adjustment not in {"raw", "none", "unadjusted"}:
            raise ValueError("日线成交行情必须绑定未复权的准入查询")
        if not set(symbols) <= set(self.plan.query.universe.instruments):
            raise ValueError("日线行情来源未覆盖交易域")
        resolver = ArtifactResolver(Path(descriptor["root"]), max_batch_bytes=memory // 8)
        self.dataset = _resolve_dataset(resolver, descriptor["reference"], plan)
        self.open_plan = open_plan
        self.open_dataset = _resolve_dataset(resolver, descriptor["open_reference"], open_plan)
        from research_pipeline.platform.daily_projection import daily_projection
        self.open_column = daily_projection(self.open_plan)["open"]
        physical = daily_projection(self.plan)
        required = ("open", "high", "low", "close", "volume")
        if not set(required) <= set(physical):
            raise ValueError("日线准入查询缺少OHLCV字段映射")
        self.columns = {name: physical[name] for name in required}
        self.code_field, self.date_field = self.plan.instrument_field, self.plan.event_time_field
        self.source_identity = descriptor["source_identity"]
        self.start, self.end = self.plan.query.time_range.start, self.plan.query.time_range.end
        self.futures_calendar = None
        if getattr(self.plan.query, "dataset_id", None) == "cn_futures.daily_bar":
            from .inputs import FuturesCalendar
            self.futures_calendar = FuturesCalendar(scope.calendar, symbols)
            self.dates = tuple(sorted({day.isoformat() for code, day in self.futures_calendar.by_key
                                      if self.start <= day <= self.end}))
        else:
            self.clock_end = datetime.combine(self.end, time(15), _ZONE)
            _, self.execution_windows = _cash_sessions(scope, symbols,
                datetime.combine(self.start, time.min, _ZONE),
                datetime.combine(self.end + timedelta(days=1), time.min, _ZONE),
                **({"lifecycle": lifecycle} if lifecycle else {}))
            self.dates = tuple(sorted(self.execution_windows))
        self._available_at = {
            day: datetime.combine(date.fromisoformat(next_day), time(9, 30), _ZONE)
            for day, next_day in zip(self.dates, self.dates[1:])
        }
        self._statistics = {"daily_queries": 0, "rows": 0, "open_rows": 0}

    def _read_batches(self, dataset, plan, day, columns):
        options = dict(columns=columns, filters=(DatasetFilter(plan.event_time_field, "eq", day),),
                       batch_size=65_536)
        if self.futures_calendar is not None and plan.temporal_selection.requires_consumer_binding:
            selection = plan.session_close_binding
            # 合约下一会话可以不同，分别按各自的消费时点选版。
            codes = sorted(code for code in plan.query.universe.instruments
                           if (code, day) in self.futures_calendar.by_key)
            # 连续同可见时点的证券一次查询，保留正式证券顺序。
            groups = groupby(codes, key=lambda code: selection.completion_time(code, day))
            return (batch for at, members in groups for batch in dataset.iter_batches_at(
                plan=plan, consumer_time=at, columns=columns, batch_size=options["batch_size"],
                filters=(*options["filters"], DatasetFilter(plan.instrument_field, "in", tuple(members)))))
        return dataset.iter_batches(**options)

    def get_day(self, day):
        value = date.fromisoformat(day)
        open_rows = {}
        for batch in self._read_batches(self.open_dataset, self.open_plan, value,
                (self.open_plan.instrument_field, self.open_column)):
            for code, price in zip(batch[self.open_plan.instrument_field].to_pylist(), batch[self.open_column].to_pylist()):
                if code in open_rows:
                    raise ValueError("日线开盘来源含重复证券")
                open_rows[code] = price
            self._statistics["open_rows"] += batch.num_rows
        names = (self.code_field, self.date_field, *self.columns.values())
        batches = self._read_batches(self.dataset, self.plan, value, names)
        self._statistics["daily_queries"] += 2
        stamp = pa.timestamp("us", tz="Asia/Shanghai")
        for batch in batches:
            size = batch.num_rows
            self._statistics["rows"] += size
            def col(field):
                return batch.column(batch.schema.get_field_index(field))
            codes = col(self.code_field).to_pylist()
            if any(code not in open_rows for code in codes):
                raise ValueError("日线缺少同证券、同日期的已准入开盘价格")
            opens = pa.array([open_rows[code] for code in codes], type=col(self.columns["open"]).type)
            if opens.to_pylist() != col(self.columns["open"]).to_pylist():
                raise ValueError("开盘来源与完整日线的原始开盘价格不一致")
            # 完整日线在下一交易日开盘可见；末日无后续会话时只供内部估值。
            arrays = {"instrument": col(self.code_field),
                "bar_start": pa.repeat(pa.scalar(datetime.combine(value, time(9, 30), _ZONE), type=stamp), size),
                "bar_end": pa.repeat(pa.scalar(datetime.combine(value, time(15), _ZONE), type=stamp), size),
                "available_time": pa.repeat(pa.scalar(self._available_at.get(day), type=stamp), size),
                "completed": pa.repeat(True, size), "quality_status": pa.repeat("pass", size),
                "interval_minutes": pa.repeat(1440, size),
                **{name: opens if name == "open" else col(field) for name, field in self.columns.items()}}
            if self.futures_calendar is not None:
                sessions = [self.futures_calendar.session(code, value) for code in codes]
                arrays["bar_start"] = pa.array([min(item.starts_at for item in session.segments if item.bar_eligible)
                                                 for session in sessions], type=stamp)
                arrays["bar_end"] = pa.array([max(item.ends_at for item in session.segments if item.bar_eligible)
                                               for session in sessions], type=stamp)
                arrays["available_time"] = pa.array([self.futures_calendar.next_open(code, value) for code in codes], type=stamp)
                arrays["trading_date"] = pa.repeat(pa.scalar(value, pa.date32()), size)
            yield pa.RecordBatch.from_arrays(list(arrays.values()), names=list(arrays))

    @property
    def statistics(self):
        return dict(self._statistics)

    def close(self):
        if self._session is not None:
            self._session.direct_reads.close()


def open_market_source(context, payload, scope, symbols, parameters, lifecycle=None):
    frequency = parameters.get("frequency", "1m")
    if frequency == "1m":
        return MinuteMarketSource(context, payload, scope, symbols, lifecycle)
    if frequency == "1d":
        return DailyMarketSource(context, payload, scope, symbols, parameters["bars_request_id"], parameters["open_request_id"], lifecycle)
    raise ValueError("行情频率仅支持1m或1d")


def _cash_lifecycle_endings(lifecycle):
    return {code: max(datetime.combine(date.fromisoformat(row["delisted_date"]) + timedelta(days=1), time.min, _ZONE),
                      datetime.fromisoformat(row["available_at"]))
            for code, row in (lifecycle or {}).items()}


def _cash_session_groups(calendar, symbols, start, end, endings):
    calendar.check_window(symbols, start, end)
    groups = {}
    for code in symbols:
        _, sessions = calendar.sessions(code, start, end)
        ending = endings.get(code)
        codes, _, _ = groups.setdefault((id(sessions), ending), ([], sessions, ending))
        codes.append(code)
    return groups.values()


def _research_sessions(market):
    from .inputs import FuturesCalendar

    plan = market.plan
    scope = market.scope
    calendar = (market.futures_calendar if market._symbols == market._research_symbols else
                FuturesCalendar(scope.calendar, market.dataset.instruments))
    for (code, day), session in calendar.by_key.items():
        for segment in session.segments:
            if (segment.bar_eligible and segment.ends_at >= plan.start_at
                    and segment.starts_at < plan.visible_end):
                yield code, day, segment.starts_at, segment.ends_at


def _schedules(market):
    by_schedule = {}
    if market.futures_calendar is None:
        plan = market.plan
        endings = _cash_lifecycle_endings(market._lifecycle)
        session_segments = {}
        for codes, sessions, ending in _cash_session_groups(market._request_calendar,
                market.dataset.instruments, plan.start_at, plan.visible_end, endings):
            segments = []
            for session in sessions:
                if ending is not None and session.start_at >= ending:
                    continue
                key = (session.trading_date, session.segments)
                shared = session_segments.get(key)
                if shared is None:
                    shared = tuple((session.trading_date, segment.starts_at, segment.ends_at)
                                   for segment in session.segments)
                    session_segments[key] = shared
                segments.extend(shared)
            by_schedule.setdefault(tuple(sorted(segments, key=lambda item: item[1])), []).extend(codes)
    else:
        by_code = {}
        for code, day, start, end in _research_sessions(market):
            by_code.setdefault(code, []).append((day, start, end))
        for code in market.dataset.instruments:
            segments = tuple(sorted(by_code.pop(code, ()), key=lambda item: item[1]))
            by_schedule.setdefault(segments, []).append(code)
    return _encode_schedules(by_schedule)


def _encode_schedules(by_schedule):
    # 共享时段表保留完整时钟；证券可以选多个不连续区间，含独有时段。
    shared = sorted({segment for schedule in by_schedule for segment in schedule},
                    key=lambda item: (item[1], item[2], item[0]))
    indices = {segment: position for position, segment in enumerate(shared)}
    groups = []
    for schedule, codes in by_schedule.items():
        ranges = []
        for segment in schedule:
            position = indices[segment]
            if ranges and position == ranges[-1][1]:
                ranges[-1][1] += 1
            else:
                ranges.append([position, position + 1])
        groups.append({"symbols": sorted(codes), "ranges": ranges})
    templates = {}
    segments = []
    for day, start, end in shared:
        template = (
            (start.date() - day).days, start.isoformat().split("T", 1)[1],
            (end.date() - day).days, end.isoformat().split("T", 1)[1],
        )
        segments.append((day, templates.setdefault(template, len(templates))))
    return {"segments": segments, "templates": list(templates), "groups": groups}


def _schedule_segment_windows(schedules):
    for day, template in schedules["segments"]:
        start_offset, start, end_offset, end = schedules["templates"][template]
        yield (day,
               datetime.combine(day + timedelta(days=start_offset), time.fromisoformat(start)),
               datetime.combine(day + timedelta(days=end_offset), time.fromisoformat(end)))


def _partition(reference, path, symbols):
    schema = pq.ParquetFile(path).schema_arrow
    timestamp_type = schema.field("dt").type

    def bound(value):
        if not timestamp_type.tz:
            value = value.astimezone(_ZONE).replace(tzinfo=None)
        return pa.scalar(value, type=timestamp_type)

    field = ds.field("dt")
    expression = ((field >= bound(reference.logical_start)) & (field < bound(reference.logical_end))
                  & ds.field("code").isin(symbols))
    fragment = ds.ParquetFileFormat().make_fragment(str(path), filesystem=fs.LocalFileSystem())
    groups = [group.id for selected in fragment.split_by_row_group(filter=expression, schema=schema)
              for group in selected.row_groups]
    return {"path": str(path), "month": reference.partition_key,
        "start_at": reference.logical_start.isoformat(), "end_at": reference.logical_end.isoformat(),
        "size": reference.size, "mtime_ticks": 621355968000000000 + reference.mtime_ns // 100,
        "row_count": reference.row_count, "row_groups": reference.row_groups,
        "timestamp_utc": timestamp_type.tz is not None, "groups": groups}


def minute_parquet_manifest(market):
    """只传递元数据。共用同一日历的证券在清单中引用同一份会话序列。"""
    dataset = market.dataset
    if dataset != build_minute_partitioned_dataset(market.plan):
        raise ValueError("LEAN分钟行情必须引用当前已准入的原始月文件")
    mandatory = {"code", "dt", "open", "high", "low", "close", "volume", "money"}
    if not mandatory <= set(dataset.allowed_columns):
        raise ValueError("LEAN分钟行情缺少已准入的行情或质量校验列")
    resolver = PartitionedDatasetResolver({"minute_data": market._root})
    partitions = []
    for reference in dataset.partitions:
        path = resolver.resolve_partition(dataset, reference.partition_key).path
        partitions.append(_partition(reference, path, dataset.instruments))
    return {"partitions": partitions, "memory_bytes": market._reader_memory,
        "quality_columns": [name for name in ("avg", "open_interest") if name in dataset.allowed_columns],
        "schedules": _schedules(market)}


_BAR_DTYPE = np.dtype([
    ("instrument", "<i4"), ("bar_start", "<i8"), ("bar_end", "<i8"),
    ("open_units", "<i8"), ("high_units", "<i8"), ("low_units", "<i8"),
    ("close_units", "<i8"), ("volume", "<i8"),
])


class FinancialDayReader:
    def __init__(self, manifest):
        from types import SimpleNamespace

        from research_pipeline.domain.minute_scope_input import (
            load_minute_scope_calendar,
            load_minute_scope_input,
        )

        from .inputs import FuturesInputs, FuturesSettlementSource, _price_encoder
        from .native_data import _verification

        self.spec = spec = json.loads(Path(manifest).read_text(encoding="utf-8"))
        source = spec["financial_day"]
        self.asset_class = spec["asset_class"]
        self.symbols = spec["symbols"]
        self.symbol_array = pa.array(self.symbols)
        self.price_encoder = _price_encoder()
        self.frequency = spec["frequency"]
        self.memory = source["memory_bytes"]
        self.future = self.asset_class == "cn_future"
        self.verification = _verification(str(Path(manifest).parent))
        scope = (load_minute_scope_input(source["scope_root"], source["scope"]) if self.future else
                 SimpleNamespace(calendar=load_minute_scope_calendar(source["scope_root"], source["scope"])))
        with activate_artifact_verification(self.verification):
            self.market = DailyMarketSource.from_frozen(source["market"], scope, self.symbols, self.memory,
                source.get("lifecycle")) if self.frequency == "1d" else None
            if self.future:
                calendar = self.market.futures_calendar if self.market is not None else None
                self.futures = FuturesInputs(scope, self.symbols, spec["dates"], calendar=calendar)
                self.settlements = FuturesSettlementSource.from_frozen(source["settlements"], self.futures, self.memory)
                self.price_scales = {code: spec["contracts"][code]["price_scale"] for code in self.symbols}
            else:
                self.price_scales = None

    def read(self, day):
        from .inputs import _convert_bar_batch

        started = perf_counter()
        batches = []
        bar_bytes = 0
        limit = self.memory // 8
        with activate_artifact_verification(self.verification):
            for batch in (() if self.market is None else self.market.get_day(day)):
                converted = _convert_bar_batch(batch, self.symbols, frequency=self.frequency,
                    price_scale=self.spec["price_scale"], price_scales=self.price_scales,
                    price_encoder=self.price_encoder, symbol_array=self.symbol_array)
                if converted is None:
                    continue
                bar_bytes += converted.num_rows * _BAR_DTYPE.itemsize
                if bar_bytes > limit:
                    raise ValueError("单日行情超过已声明内存额度")
                rows = np.empty(converted.num_rows, dtype=_BAR_DTYPE)
                rows["instrument"] = pc.index_in(converted["instrument_id"], value_set=self.symbol_array).to_numpy()
                for name in _BAR_DTYPE.names[1:]:
                    rows[name] = pc.cast(converted[name], pa.int64()).to_numpy(zero_copy_only=False)
                batches.append(rows)
            bars_at = perf_counter()
            rules = []
            settlements = []
            if self.future:
                rules = self.futures._rules.get(day, [])
                settlements = self.settlements.for_header(day)
        # 规则和结算按托管对象计费。字符串保留供应商的实际来源引用。
        bar_bytes += sum(224 + 2 * (len(row["source_ref"]) + len(row["instrument_id"])) for row in rules)
        bar_bytes += sum(128 + 2 * (len(row["source_ref"]) + len(row["instrument_id"])) for row in settlements)
        if bar_bytes > limit:
            raise ValueError("单日行情及金融事件超过已声明内存额度")
        if len(batches) == 1:
            bars = memoryview(batches[0]).cast("B")
        else:
            bars = b"".join(memoryview(batch).cast("B") for batch in batches)
        return bars, rules, settlements, bars_at - started, perf_counter() - bars_at


@lru_cache(maxsize=1)
def _financial_day_reader(manifest):
    from .native_data import _binding_lock, _launcher_verification

    # 与订阅首次解析串行，避免同时在同一个保活连接上核验来源。
    with _binding_lock:
        _launcher_verification(str(Path(manifest).parent))
        return FinancialDayReader(manifest)
