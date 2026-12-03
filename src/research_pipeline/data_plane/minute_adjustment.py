"""股票与 ETF 的 PIT 公司行动、分钟复权快照和流式变换。"""

from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal, ROUND_HALF_UP
from itertools import groupby
import math
from sys import getsizeof
from typing import Iterable, Iterator, Mapping, Sequence
from zoneinfo import ZoneInfo

from research_pipeline.catalog import (
    AdjustmentFactorSegment,
    AdjustmentFactorSnapshot,
)
from research_pipeline.domain import CorporateAction, InstrumentKey, resolve_corporate_actions
from research_pipeline.domain.corporate_action_source import (
    canonical_cn_etf_instrument_id,
    compile_cn_stock_corporate_action_rows,
    corporate_action_snapshot_hash,
    stock_financial_entitlement_exclusions,
)
from research_pipeline.platform import typed_canonical_hash

from .dataset_files import (
    DatasetFilter,
    _TemporalBatch,
    _filter_expression,
    _query_dataset_filters,
    iter_temporal_source_batches,
)
from .errors import ProviderExecutionError, QualityGateError, SnapshotIntegrityError
from .minute_quality import audit_adjustment_gate


ADJUSTMENT_SNAPSHOT_ARTIFACT = "data.adjustment-factor-snapshot.v1"
MINUTE_ADJUSTMENT_MANIFEST_VERSION = "minute-adjustment-manifest-v1"
_ZONE = ZoneInfo("Asia/Shanghai")
_PRICE_FIELDS = ("open", "high", "low", "close", "avg")
_DAILY_FACTOR_FIELDS = {
    "cn_stock": (
        "fld_equity_daily_date", "fld_equity_daily_code",
        "fld_equity_daily_close", "fld_equity_daily_factor",
    ),
    "cn_etf": ("fld_etf_date", "fld_etf_code", "fld_etf_close", "fld_etf_factor"),
}


@dataclass(frozen=True)
class MinuteAdjustmentManifest:
    mode: str
    input_reference_id: str
    snapshot_identity_hashes: tuple[str, ...]
    output_rows: int
    output_batches: int
    contract_version: str = MINUTE_ADJUSTMENT_MANIFEST_VERSION

    @property
    def artifact_id(self) -> str:
        return typed_canonical_hash(self.to_dict())

    def to_dict(self) -> dict[str, object]:
        return {
            "mode": self.mode,
            "input_reference_id": self.input_reference_id,
            "snapshot_identity_hashes": list(self.snapshot_identity_hashes),
            "output_rows": self.output_rows,
            "output_batches": self.output_batches,
            "contract_version": self.contract_version,
        }


def round_ex_reference_price(value: Decimal, *, asset_class: str) -> Decimal:
    """只对交易所除权参考价按报价位数做半入舍位。"""

    if not value.is_finite() or value <= 0:
        raise QualityGateError("未舍位除权参考价必须是正有限数")
    scale = {"cn_stock": Decimal("0.01"), "cn_etf": Decimal("0.001")}.get(
        asset_class
    )
    if scale is None:
        raise QualityGateError("除权参考价只支持股票和 ETF")
    return value.quantize(scale, rounding=ROUND_HALF_UP)


def build_adjustment_factor_snapshot(
    *,
    instrument_id: str,
    asset_class: str,
    as_of: datetime,
    applicable_start: datetime,
    applicable_end: datetime,
    initial_factor_date: date,
    initial_factor: Decimal,
    source_revision_hash: str,
    corporate_actions: Sequence[CorporateAction],
    effective_times: Mapping[date, datetime],
    previous_closes: Mapping[date, Decimal],
    stock_openings: Mapping[date, tuple[Decimal, Decimal | None]] | None = None,
) -> AdjustmentFactorSnapshot:
    """从股票开盘观测或前一已完成日和公司行动构造单标的快照。"""

    _require_aware(as_of, "as_of")
    _require_aware(applicable_start, "applicable_start")
    _require_aware(applicable_end, "applicable_end")
    if applicable_start >= applicable_end or as_of < applicable_start:
        raise QualityGateError("复权快照时间范围无效")
    if not initial_factor.is_finite() or initial_factor <= 0:
        raise QualityGateError("初始 factor 必须是正有限数")
    if asset_class not in {"cn_stock", "cn_etf"}:
        raise QualityGateError("复权快照只支持股票和 ETF")
    if stock_openings is not None and (asset_class != "cn_stock" or not stock_openings):
        raise QualityGateError("股票开盘因子仅支持有开盘观测的 cn_stock")

    actions_by_date: dict[date, tuple[CorporateAction, ...]] = {}
    for effective_date in sorted({item.effective_date for item in corporate_actions}):
        effective_at = (datetime.combine(effective_date, time(9, 30), _ZONE)
                        if stock_openings is not None else effective_times.get(effective_date))
        if effective_at is None:
            raise QualityGateError("公司行动缺少生效时点")
        _require_aware(effective_at, "effective_at")
        if not applicable_start <= effective_at < applicable_end:
            continue
        segment_as_of = min(effective_at, as_of)
        resolved = resolve_corporate_actions(
            tuple(corporate_actions),
            as_of=segment_as_of,
            effective_date=effective_date,
        )
        if resolved:
            actions_by_date[effective_date] = resolved

    segments: list[AdjustmentFactorSegment] = []
    current_start = applicable_start
    current_factor = initial_factor
    current_action_hashes: tuple[str, ...] = ()
    current_available = applicable_start
    current_unrounded: Decimal | None = None
    current_reference: Decimal | None = None
    included: list[CorporateAction] = []

    def append_until(end: datetime) -> None:
        if current_start >= end:
            return
        segments.append(AdjustmentFactorSegment(
            current_start.isoformat(timespec="seconds"),
            end.isoformat(timespec="seconds"),
            _decimal_text(current_factor),
            current_available.isoformat(timespec="seconds"),
            _decimal_text(current_factor / initial_factor),
            current_action_hashes,
            None if current_unrounded is None else _decimal_text(current_unrounded),
            None if current_reference is None else _decimal_text(current_reference),
        ))

    transitions = sorted(actions_by_date.keys() | (stock_openings or {}).keys())
    for effective_date in transitions:
        actions = actions_by_date.get(effective_date, ())
        if stock_openings is not None:
            effective_at = datetime.combine(effective_date, time(9, 30), _ZONE)
            if effective_at >= applicable_end or effective_at > as_of:
                continue
            observation = stock_openings.get(effective_date)
            if observation is None:
                raise QualityGateError(f"公司行动缺少股票开盘观测: {effective_date}")
            next_factor, reference = observation
            if not next_factor.is_finite() or next_factor <= 0:
                raise QualityGateError(f"股票开盘 factor 必须是正有限数: {effective_date}")
            if reference is not None and (not reference.is_finite() or reference <= 0):
                raise QualityGateError(f"股票开盘前收必须是正有限数: {effective_date}")
            if effective_at > applicable_start and next_factor == current_factor and not actions:
                continue
            # 首日盘中起跑可直接消费当天已可见的开盘观测。
            effective_at = max(effective_at, applicable_start)
            if next_factor == current_factor and not actions:
                reference = None
            unrounded = reference
        else:
            effective_at = effective_times[effective_date]
            previous_close = previous_closes.get(effective_date)
            if previous_close is None or not previous_close.is_finite() or previous_close <= 0:
                raise QualityGateError("公司行动缺少正有限前收盘价")
            next_factor, unrounded, reference = _apply_actions_to_factor(
                current_factor=current_factor,
                previous_close=previous_close,
                actions=actions,
                asset_class=asset_class,
            )
        append_until(effective_at)
        included.extend(actions)
        current_start = effective_at
        current_factor = next_factor
        current_action_hashes = tuple(sorted(item.action_hash for item in actions))
        current_available = (datetime.combine(effective_date, time(9, 30), _ZONE)
                             if stock_openings is not None else
                             max(item.announcement_available_time for item in actions))
        current_unrounded = unrounded
        current_reference = reference
    append_until(applicable_end)
    if not segments:
        raise QualityGateError("复权快照没有可消费 factor segment")

    included_hashes = tuple(sorted(item.action_hash for item in included))
    provisional = {
        "instrument_id": instrument_id,
        "asset_class": asset_class,
        "as_of": as_of.isoformat(timespec="seconds"),
        "initial_factor_date": initial_factor_date.isoformat(),
        "initial_factor": _decimal_text(initial_factor),
        "segments": [item.to_dict() for item in segments],
        "included_action_hashes": list(included_hashes),
        "source_revision_hash": source_revision_hash,
        **({"factor_source": "stock_session_open"} if stock_openings is not None else {}),
    }
    factor_snapshot_hash = typed_canonical_hash(provisional)
    event_available = max(
        (item.announcement_available_time for item in included),
        default=applicable_start,
    )
    return AdjustmentFactorSnapshot(
        factor_snapshot_hash,
        as_of.isoformat(timespec="seconds"),
        applicable_start.isoformat(timespec="seconds"),
        event_available.isoformat(timespec="seconds"),
        applicable_start.isoformat(timespec="seconds"),
        applicable_end.isoformat(timespec="seconds"),
        source_revision_hash,
        instrument_id,
        asset_class,
        initial_factor_date.isoformat(),
        _decimal_text(initial_factor),
        tuple(segments),
        included_hashes,
        factor_source="stock_session_open" if stock_openings is not None else "corporate_actions",
    )


def daily_factor_fields(asset_class: str) -> tuple[str, str, str, str]:
    try:
        return _DAILY_FACTOR_FIELDS[asset_class]
    except KeyError as exc:
        raise ValueError("复权快照只支持股票和 ETF") from exc


def require_minute_price_mode(
    payload: Mapping[str, object], *, consumer: str, expected_mode: str
) -> str:
    """让 Feature/Label/Simulation 直接消费真实价格语义，而不是参数声明。"""

    if expected_mode not in {"raw", "pre", "post"}:
        raise QualityGateError("分钟价格消费者声明了未知模式")
    observed = payload.get("price_mode")
    if observed != expected_mode:
        raise QualityGateError(
            f"{consumer} 只接受 {expected_mode} 分钟价格，实际为 {observed!r}"
        )
    return expected_mode


def rebase_pre_window(
    rows: Sequence[Mapping[str, object]],
    *,
    snapshot: AdjustmentFactorSnapshot,
    candidate_actions: Sequence[CorporateAction],
    effective_times: Mapping[date, datetime],
    previous_closes: Mapping[date, Decimal],
    selection_at: datetime,
) -> tuple[dict[str, object], ...]:
    """按单个 Feature decision 或 Label available time 临时生成 pre 窗口。"""

    _require_aware(selection_at, "selection_at")
    if selection_at > datetime.fromisoformat(snapshot.as_of):
        raise QualityGateError("pre 窗口选择时点晚于快照研究时钟")
    if not rows:
        return ()
    factors = _decision_factor_transitions(
        snapshot=snapshot,
        candidate_actions=candidate_actions,
        effective_times=effective_times,
        previous_closes=previous_closes,
        selection_at=selection_at,
    )
    anchor_factor = _factor_at_transitions(factors, selection_at)
    output: list[dict[str, object]] = []
    for row in rows:
        observed = row.get("bar_end")
        if not isinstance(observed, datetime) or observed.tzinfo is None:
            raise QualityGateError("pre 窗口 bar_end 必须是带时区时间")
        if observed > selection_at:
            raise QualityGateError("pre 窗口不能消费选择时点之后的 bar")
        if row.get("adjustment_mode") != "post":
            raise QualityGateError("pre 窗口只能从带 factor lineage 的 post bar 重定基")
        if row.get("factor_snapshot_hash") != snapshot.snapshot_identity_hash:
            raise QualityGateError("pre 窗口 bar 与 PIT 快照身份不一致")
        post_factor = _positive_row_decimal(row.get("factor"), "factor")
        target_factor = _factor_at_transitions(factors, observed)
        ratio = target_factor / anchor_factor
        transformed = dict(row)
        for field in _PRICE_FIELDS:
            value = row.get(field)
            transformed[field] = (
                None
                if value is None
                else float(Decimal(str(value)) / post_factor * ratio)
            )
        volume = row.get("volume")
        transformed["volume"] = (
            None
            if volume is None
            else float(Decimal(str(volume)) * post_factor / ratio)
        )
        transformed["factor"] = float(target_factor)
        transformed["adjustment_ratio"] = float(ratio)
        transformed["adjustment_mode"] = "pre"
        transformed["adjustment_anchor_factor"] = float(anchor_factor)
        output.append(transformed)
    return tuple(output)


class MinuteAdjustmentStream(Iterator[object]):
    """逐批应用 factor；只保留每个标的的当前 segment 指针。"""

    def __init__(
        self,
        source: Iterable[object],
        *,
        snapshots: Mapping[str, AdjustmentFactorSnapshot],
        included_actions: Mapping[str, tuple[CorporateAction, ...]],
        mode: str,
        relative_tolerance: float = 1e-12,
    ) -> None:
        if mode != "post":
            raise QualityGateError("分钟复权流只物化 post；pre 必须按消费窗口重定基")
        if not snapshots:
            raise QualityGateError("分钟复权流缺少快照")
        if relative_tolerance <= 0 or not math.isfinite(relative_tolerance):
            raise QualityGateError("分钟复权关系容差无效")
        if set(snapshots) != set(included_actions):
            raise QualityGateError("分钟复权快照与公司行动标的集合不一致")
        for instrument_id, snapshot in snapshots.items():
            if snapshot.instrument_id != instrument_id:
                raise QualityGateError("分钟复权快照 instrument 身份不一致")
            actions = tuple(included_actions[instrument_id])
            audit_adjustment_gate(
                source_adjustment_mode=mode,
                snapshot=snapshot,
                corporate_action_snapshot_hash=corporate_action_snapshot_hash(actions),
                included_actions=actions,
                relative_tolerance=relative_tolerance,
            )
        self._source = source
        self._snapshots = dict(snapshots)
        self._mode = mode
        self._relative_tolerance = relative_tolerance
        self._iterator = self._iterate()
        self._rows = 0
        self._batches = 0
        self._manifest: MinuteAdjustmentManifest | None = None

    @property
    def manifest(self) -> MinuteAdjustmentManifest:
        if self._manifest is None:
            raise ProviderExecutionError("分钟复权流尚未完整消费")
        return self._manifest

    def __iter__(self) -> "MinuteAdjustmentStream":
        return self

    def __next__(self) -> object:
        return next(self._iterator)

    def _iterate(self) -> Iterator[object]:
        import pyarrow as pa

        previous_key: tuple[str, datetime] | None = None
        for batch in self._source:
            names = tuple(batch.schema.names)
            forbidden = {"factor", "adjustment_ratio", "adjustment_mode", "factor_snapshot_hash"}
            if forbidden & set(names):
                raise ProviderExecutionError("分钟 raw 输入包含复权输出保留字段")
            rows = []
            for row in batch.to_pylist():
                code = str(row.get("code", ""))
                observed = row.get("dt")
                if not code or not isinstance(observed, datetime):
                    raise ProviderExecutionError("分钟复权输入缺少 code/dt")
                aware = observed.replace(tzinfo=_ZONE) if observed.tzinfo is None else observed.astimezone(_ZONE)
                key = code, aware
                if previous_key is not None and key <= previous_key:
                    raise ProviderExecutionError("分钟复权输入必须按 code,dt 严格递增")
                previous_key = key
                snapshot = self._snapshots.get(code)
                if snapshot is None:
                    raise ProviderExecutionError("分钟复权输入标的缺少 PIT 快照")
                segment = snapshot.segment_at(aware)
                factor = Decimal(segment.factor)
                ratio = factor
                transformed = dict(row)
                for field in _PRICE_FIELDS:
                    value = row.get(field)
                    transformed[field] = None if value is None else float(value) * float(ratio)
                volume = row.get("volume")
                transformed["volume"] = None if volume is None else float(volume) / float(ratio)
                transformed["money"] = row.get("money")
                transformed.update({
                    "factor": float(factor),
                    "adjustment_ratio": float(ratio),
                    "adjustment_mode": self._mode,
                    "factor_snapshot_hash": snapshot.snapshot_identity_hash,
                })
                _audit_transformed_row(row, transformed, float(ratio), self._relative_tolerance)
                rows.append(transformed)
                self._rows += 1
            self._batches += 1
            schema = pa.schema([
                *batch.schema,
                ("factor", pa.float64()),
                ("adjustment_ratio", pa.float64()),
                ("adjustment_mode", pa.string()),
                ("factor_snapshot_hash", pa.string()),
            ])
            yield pa.RecordBatch.from_pylist(rows, schema=schema)
        self._manifest = MinuteAdjustmentManifest(
            self._mode,
            _input_reference_id(self._source),
            tuple(sorted(item.snapshot_identity_hash for item in self._snapshots.values())),
            self._rows,
            self._batches,
        )


def execute_minute_adjustment(
    source: Iterable[object],
    *,
    snapshots: Mapping[str, AdjustmentFactorSnapshot],
    included_actions: Mapping[str, tuple[CorporateAction, ...]],
    mode: str,
    relative_tolerance: float = 1e-12,
) -> MinuteAdjustmentStream:
    return MinuteAdjustmentStream(
        source,
        snapshots=snapshots,
        included_actions=included_actions,
        mode=mode,
        relative_tolerance=relative_tolerance,
    )


def _cash_per_share(action: CorporateAction) -> Decimal:
    if action.cash_per_share_units:
        return Decimal(action.cash_per_share_units) / Decimal(100)
    return Decimal(action.cash_per_share_microunits) / Decimal(1_000_000)


def _apply_actions_to_factor(
    *,
    current_factor: Decimal,
    previous_close: Decimal,
    actions: Sequence[CorporateAction],
    asset_class: str,
) -> tuple[Decimal, Decimal, Decimal]:
    cash_per_share = Decimal(0)
    quantity_multiplier = Decimal(1)
    for action in actions:
        if action.kind == "cash_dividend":
            cash_per_share += _cash_per_share(action)
        elif action.kind in {"stock_dividend", "split", "reverse_split"}:
            quantity_multiplier *= (
                Decimal(action.ratio_numerator) / Decimal(action.ratio_denominator)
            )
        elif action.kind == "rights":
            raise QualityGateError("股票来源缺少配股价/比例，不能构造复权快照")
        else:
            raise QualityGateError(f"公司行动类型不能用于分钟复权: {action.kind}")
    unrounded = (previous_close - cash_per_share) / quantity_multiplier
    reference = round_ex_reference_price(unrounded, asset_class=asset_class)
    next_factor = current_factor * previous_close / reference
    if not next_factor.is_finite() or next_factor <= 0:
        raise QualityGateError("公司行动生成了无效 factor")
    return next_factor, unrounded, reference


def _decision_factor_transitions(
    *,
    snapshot: AdjustmentFactorSnapshot,
    candidate_actions: Sequence[CorporateAction],
    effective_times: Mapping[date, datetime],
    previous_closes: Mapping[date, Decimal],
    selection_at: datetime,
) -> tuple[tuple[datetime, Decimal], ...]:
    if snapshot.factor_source == "stock_session_open":
        snapshot.segment_at(selection_at)
        return tuple(
            (datetime.fromisoformat(segment.starts_at), Decimal(segment.factor))
            for segment in snapshot.factor_segments
            if datetime.fromisoformat(segment.available_at) <= selection_at
        )
    transitions: list[tuple[datetime, Decimal]] = [
        (datetime.fromisoformat(snapshot.applicable_start), Decimal(snapshot.initial_factor))
    ]
    current_factor = Decimal(snapshot.initial_factor)
    for effective_date in sorted({item.effective_date for item in candidate_actions}):
        effective_at = effective_times.get(effective_date)
        previous_close = previous_closes.get(effective_date)
        if effective_at is None or previous_close is None:
            raise QualityGateError("decision-scoped 复权缺少生效时点或前收盘价")
        _require_aware(effective_at, "effective_at")
        if effective_at > selection_at:
            continue
        actions = resolve_corporate_actions(
            tuple(candidate_actions),
            as_of=selection_at,
            effective_date=effective_date,
        )
        if not actions:
            continue
        current_factor, _, _ = _apply_actions_to_factor(
            current_factor=current_factor,
            previous_close=previous_close,
            actions=actions,
            asset_class=snapshot.asset_class,
        )
        transitions.append((effective_at, current_factor))
    return tuple(transitions)


def _factor_at_transitions(
    transitions: Sequence[tuple[datetime, Decimal]], observed_at: datetime
) -> Decimal:
    result: Decimal | None = None
    for starts_at, factor in transitions:
        if starts_at > observed_at:
            break
        result = factor
    if result is None:
        raise QualityGateError("decision-scoped factor 未覆盖消费时点")
    return result


def _positive_row_decimal(value: object, name: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except Exception as exc:
        raise QualityGateError(f"pre 窗口 {name} 不是数值") from exc
    if not result.is_finite() or result <= 0:
        raise QualityGateError(f"pre 窗口 {name} 必须为正有限数")
    return result


def _audit_transformed_row(
    raw: Mapping[str, object],
    adjusted: Mapping[str, object],
    ratio: float,
    tolerance: float,
) -> None:
    for field in _PRICE_FIELDS:
        source = raw.get(field)
        target = adjusted.get(field)
        if source is None:
            if target is not None:
                raise ProviderExecutionError("分钟复权破坏了价格 NULL 语义")
        elif not math.isclose(float(target), float(source) * ratio, rel_tol=tolerance, abs_tol=tolerance):
            raise ProviderExecutionError("分钟复权价格关系不一致")
    source_volume = raw.get("volume")
    target_volume = adjusted.get("volume")
    if source_volume is None:
        if target_volume is not None:
            raise ProviderExecutionError("分钟复权破坏了 volume NULL 语义")
    elif not math.isclose(
        float(target_volume), float(source_volume) / ratio,
        rel_tol=tolerance, abs_tol=tolerance,
    ):
        raise ProviderExecutionError("分钟复权 volume 关系不一致")
    if adjusted.get("money") != raw.get("money"):
        raise ProviderExecutionError("分钟复权不得改变 money")


def _decimal_text(value: Decimal) -> str:
    return format(value, "f")


def _require_aware(value: datetime, name: str) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise QualityGateError(f"{name} 必须带时区")


def _input_reference_id(source: Iterable[object]) -> str:
    for field in ("source_identity", "reference_id", "content_hash"):
        value = getattr(source, field, None)
        if isinstance(value, str) and len(value) == 64:
            return value
    raise ProviderExecutionError("分钟复权输入必须提供已有来源身份")


def adjustment_source_datetime(value: object) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(str(value))
    return parsed.replace(tzinfo=_ZONE) if parsed.tzinfo is None else parsed.astimezone(_ZONE)


def adjustment_source_date(value: object, field: str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(str(value))
    except ValueError as exc:
        raise ValueError(f"{field} 不是有效日期") from exc


_STOCK_ACTION_FIELDS = {
    "action_id": "fld_ca_id",
    "code": "fld_ca_code",
    "announcement_date": "fld_ca_implementation_pub_date",
    "cash_per_ten": "fld_ca_cash_per_ten",
    "stock_dividend_per_ten": "fld_ca_stock_per_ten",
    "transfer_per_ten": "fld_ca_transfer_per_ten",
    "record_date": "fld_ca_record_date",
    "ex_date": "fld_ca_ex_date",
    "cash_arrival_date": "fld_ca_cash_arrival_date",
    "stock_arrival_date": "fld_ca_stock_arrival_date",
    "listing_date": "fld_ca_listing_date",
    "plan_progress": "fld_ca_plan_progress",
}
STOCK_ACTION_FACT_FIELDS = (
    *_STOCK_ACTION_FIELDS.values(), "fld_ca_status", "fld_ca_note",
    "fld_ca_transfer_arrival_date",
)


def _stock_action_rows(
    rows: Iterable[Mapping[str, object]],
    *,
    instrument_id: str,
) -> tuple[dict[str, object], ...]:
    required = set(_STOCK_ACTION_FIELDS.values()) | {"fld_ca_status"}
    visible = []
    for source in rows:
        missing = required - set(source)
        if missing:
            raise ValueError(f"股票公司行动工件缺少字段: {sorted(missing)}")
        if str(source["fld_ca_code"]) != instrument_id:
            continue
        if source["fld_ca_status"] not in (None, 0) or source["fld_ca_plan_progress"] != "实施方案":
            continue
        row = {logical: source[physical] for logical, physical in _STOCK_ACTION_FIELDS.items()}
        row["announcement_date"] = adjustment_source_date(
            source["fld_ca_implementation_pub_date"],
            "fld_ca_implementation_pub_date",
        )
        row["note"] = source.get("fld_ca_note")
        row["revision"] = int(source.get("__revision", 1))
        if "fld_ca_transfer_arrival_date" in source:
            row["transfer_arrival_date"] = source["fld_ca_transfer_arrival_date"]
        visible.append(row)
    return tuple(visible)


def _compile_stock_action_members(
    rows_by_instrument, *, reference, trading_sessions, contract_version,
    missing_date_policy, exclusions,
):
    normalized = [
        row
        for code, rows in rows_by_instrument.items()
        for row in _stock_action_rows(rows, instrument_id=code)
    ]
    if contract_version == 2:
        source_id = (
            reference.source_identity if reference.contract_version == "direct-dataset-ref-v1"
            else reference.physical_snapshot_id
        )
        for row in normalized:
            row["source_ref"] = f"{source_id}#{row['action_id']}"
    return compile_cn_stock_corporate_action_rows(
        normalized, trading_sessions=trading_sessions,
        allow_post_effective_visibility=True, contract_version=contract_version,
        missing_date_policy=missing_date_policy, financial_entitlement_exclusions=exclusions,
    )


def compile_stock_actions(
    rows, *, instrument_id, reference, trading_sessions, contract_version,
    missing_date_policy="error", exclusions=None,
):
    return _compile_stock_action_members(
        {instrument_id: rows}, reference=reference, trading_sessions=trading_sessions,
        contract_version=contract_version, missing_date_policy=missing_date_policy,
        exclusions=exclusions,
    )


def _announcement_clock(
    sessions: tuple[date, ...], publication: date, *, has_market_calendar: bool,
    missing_next: str, incomplete_calendar: str,
) -> datetime:
    index = bisect_right(sessions, publication)
    if index == len(sessions):
        raise ValueError(missing_next)
    next_session = sessions[index]
    if (
        (not has_market_calendar or index == 0)
        and next_session != publication + timedelta(days=1)
    ):
        raise ValueError(incomplete_calendar)
    return datetime.combine(next_session, time(9, 15), _ZONE)


def compile_stock_action_datasets(
    *, action_source, trading_sessions, instrument_ids, applicable_start, applicable_end,
    as_of, max_bytes, missing_date_policy="error", financial_entitlement_exclusions=(),
    contract_version=2,
) -> dict[str, tuple[CorporateAction, ...]]:
    """一次读取有界版本流，按实际公告时钟编译除权或账户权益事实。"""
    import pyarrow as pa
    import pyarrow.compute as pc

    dataset, reference, plan = action_source
    temporal = plan.temporal_selection
    id_field, code_field = "fld_ca_id", "fld_ca_code"
    publication_field, ex_field = "fld_ca_implementation_pub_date", "fld_ca_ex_date"
    record_field = "fld_ca_record_date"
    visibility, revision = temporal.visibility_filter, temporal.revision_selector
    if (
        plan.query.dataset_id != "cn_corporate_action.events" or plan.query.limit is not None
        or tuple(plan.primary_key) != (id_field,)
        or not temporal.requires_consumer_binding or visibility is None
        or tuple(visibility.time_fields) != ((publication_field, False),)
        or revision is None or tuple(revision.entity_fields) != (id_field,)
        or tuple(revision.order_fields) != (publication_field,)
        or temporal.effective_interval_selector is not None or temporal.session_close_selection is not None
    ):
        raise ValueError("股票公司行动请求必须绑定当前事件公告规则且无行数截断")
    columns = temporal.required_scan_fields
    if (not set(STOCK_ACTION_FACT_FIELDS) <= set(plan.query.field_ids)
            or not set(columns) <= set(plan.query.field_ids)):
        raise ValueError("股票公司行动请求缺少编译权益和版本选择所需字段")
    start = applicable_start.astimezone(_ZONE)
    end = applicable_end.astimezone(_ZONE)
    as_of = as_of.astimezone(_ZONE)
    sessions = tuple(trading_sessions)
    if not sessions or sessions != tuple(sorted(set(sessions))):
        raise ValueError("股票公司行动交易日历须有序、非空且无重复")
    query_range = plan.query.time_range
    if query_range.start > start.date() or query_range.end < end.date():
        raise ValueError("股票公司行动请求未覆盖适用窗口")
    as_of_date = adjustment_source_date(plan.query.as_of, "as_of") if plan.query.as_of is not None else None
    instruments = set(instrument_ids)
    filters = _query_dataset_filters(plan)
    expression = _filter_expression(filters, allowed_columns=columns, schema=dataset.schema)
    by_code = {code: [] for code in sorted(instruments)}

    def records():
        total_bytes = 0
        for batch in iter_temporal_source_batches(
            dataset, plan=plan, filters=filters,
            batch_size=min(8192, dataset.max_batch_rows),
        ):
            total_bytes += batch.nbytes
            if total_bytes > max_bytes:
                raise ValueError("股票公司行动事实超过节点内存预算")
            flags = None
            if expression is not None:
                table = pa.Table.from_batches([batch]).append_column(
                    "__action_row", pa.array(range(batch.num_rows), type=pa.int32()),
                )
                filtered = table.filter(expression)
                if filtered.num_rows == 0:
                    flags = False
                elif filtered.num_rows < batch.num_rows:
                    flags = pc.is_in(
                        table["__action_row"],
                        value_set=filtered["__action_row"].combine_chunks(),
                    ).to_pylist()
            for index, row in enumerate(batch.to_pylist()):
                row["__matches_query"] = (
                    True if flags is None else (False if flags is False else flags[index])
                )
                yield row

    for source_id, history in groupby(records(), key=lambda row: row[id_field]):
        versions = tuple(history)
        matching_publications = {row[publication_field] for row in versions if row["__matches_query"]}
        in_window = any(
            row[code_field] in instruments
            and start <= datetime.combine(adjustment_source_date(row[ex_field], ex_field), time(9, 30), _ZONE) < end
            for row in versions
        )
        pending_record = contract_version == 2 and any(
            row[code_field] in instruments
            and datetime.combine(adjustment_source_date(row[ex_field], ex_field), time(9, 30), _ZONE) > end
            and start <= datetime.combine(adjustment_source_date(row[record_field], record_field), time(15), _ZONE) <= end
            for row in versions
        )
        if not in_window and not pending_record:
            continue
        if len({(row[code_field], row[ex_field]) for row in versions}) != 1:
            raise ValueError(f"股票公司行动历史修订改变证券或生效日: action_id={source_id}")
        # 日期粒度来源在下一真实会话开盘流程开始时才可见。
        selectable = tuple(
            row for row in versions
            if as_of_date is None or adjustment_source_date(row[publication_field], publication_field) <= as_of_date
        )
        visible_at = set()
        for row in selectable:
            publication = adjustment_source_date(row[publication_field], publication_field)
            if publication >= as_of.date():
                continue
            clock = _announcement_clock(
                sessions, publication, has_market_calendar=True,
                missing_next="股票公司行动公告区间缺少完整市场日历",
                incomplete_calendar="股票公司行动公告区间缺少完整市场日历",
            )
            if clock <= as_of:
                visible_at.add(clock)
        selected_publications = set()
        for clock in sorted(visible_at):
            for row in temporal.select_records(selectable, consumer_time=clock):
                publication = row[publication_field]
                if publication in selected_publications:
                    continue
                selected_publications.add(publication)
                if publication in matching_publications:
                    by_code[row[code_field]].append({**row, "__revision": len(selected_publications)})
        if in_window and not selected_publications:
            raise ValueError(f"股票公司行动在研究时钟前没有可选择的历史版本: action_id={source_id}")

    exclusions = stock_financial_entitlement_exclusions(financial_entitlement_exclusions)
    actions = _compile_stock_action_members(
        by_code, reference=reference, trading_sessions=sessions, contract_version=contract_version,
        missing_date_policy=missing_date_policy, exclusions=exclusions,
    )
    codes_by_hash = {
        InstrumentKey(code, "cn_stock", code.rpartition(".")[2], "CNY", "stock").instrument_hash: code
        for code, rows in by_code.items() if rows
    }
    result = {code: [] for code in by_code}
    for action in actions:
        result[codes_by_hash[action.instrument_hash]].append(action)
    return {code: tuple(selected) for code, selected in result.items()}


def normalize_etf_action_rows(
    rows: tuple[dict[str, object], ...],
    *,
    instrument_id: str,
) -> tuple[dict[str, object], ...]:
    fields = {
        "action_id": "fld_etf_ca_id",
        "code": "fld_etf_ca_code",
        "publication_date": "fld_etf_ca_pub_date",
        "event_id": "fld_etf_ca_event_id",
        "event": "fld_etf_ca_event",
        "process_id": "fld_etf_ca_process_id",
        "cash_per_share": "fld_etf_ca_cash_per_share",
        "split_ratio": "fld_etf_ca_split_ratio",
        "record_date": "fld_etf_ca_record_date",
        "ex_date": "fld_etf_ca_ex_date",
        "pay_date": "fld_etf_ca_pay_date",
        "status": "fld_etf_ca_status",
        "source_added_at": "fld_etf_ca_add_time",
        "source_revised_at": "fld_etf_ca_mod_time",
    }
    visible = []
    for source in rows:
        missing = set(fields.values()) - set(source)
        if missing:
            raise ValueError(f"ETF 公司行动工件缺少字段: {sorted(missing)}")
        source_instrument_id = canonical_cn_etf_instrument_id(
            str(source["fld_etf_ca_code"])
        )
        if source_instrument_id != instrument_id:
            continue
        row = {logical: source[physical] for logical, physical in fields.items()}
        row["publication_date"] = adjustment_source_date(
            source["fld_etf_ca_pub_date"], "fld_etf_ca_pub_date"
        )
        row["source_added_at"] = adjustment_source_datetime(source["fld_etf_ca_add_time"])
        row["source_revised_at"] = adjustment_source_datetime(source["fld_etf_ca_mod_time"])
        row["revision"] = int(source.get("__revision", 1))
        visible.append(row)
    return tuple(visible)


def select_corporate_action_history(
    dataset,
    plan,
    *,
    instrument_ids: tuple[str, ...],
    asset_class: str,
    trading_sessions: tuple[date, ...],
    applicable_start: datetime,
    applicable_end: datetime,
    as_of: datetime,
    initial_listing_dates: Mapping[str, date],
    has_market_calendar: bool,
    max_bytes: int,
) -> dict[str, tuple[dict[str, object], ...]]:
    """从正式时态计划收集窗口内各次真实可见的公司行动版本。"""
    import pyarrow as pa

    fields = {
        "cn_stock": {
            "id": "fld_ca_id",
            "code": "fld_ca_code",
            "publication": "fld_ca_implementation_pub_date",
            "added": "fld_ca_add_time",
            "revised": "fld_ca_mod_time",
            "effective": "fld_ca_ex_date",
        },
        "cn_etf": {
            "id": "fld_etf_ca_id",
            "code": "fld_etf_ca_code",
            "publication": "fld_etf_ca_pub_date",
            "added": "fld_etf_ca_add_time",
            "revised": "fld_etf_ca_mod_time",
            "effective": "fld_etf_ca_ex_date",
        },
    }
    try:
        role = fields[asset_class]
    except KeyError as exc:
        raise ValueError("公司行动历史只支持股票和 ETF") from exc
    temporal = plan.temporal_selection
    visibility = temporal.visibility_filter
    revision = temporal.revision_selector
    if (
        not temporal.requires_consumer_binding
        or visibility is None
        or visibility.available_time_field != role["publication"]
        or visibility.inclusive
        or (asset_class == "cn_etf" and role["added"] not in visibility.additional_time_fields)
        or (asset_class == "cn_stock" and visibility.additional_time_fields)
        or revision is None
        or not revision.order_fields
        or revision.order_fields[0] != (
            role["publication"] if asset_class == "cn_stock" else role["revised"]
        )
    ):
        raise ValueError("公司行动 request 与对应市场的公告可见性 policy 不一致")
    required = tuple(dict.fromkeys(role.values()))
    if asset_class == "cn_stock":
        required += ("fld_ca_note",)
    if initial_listing_dates:
        required += ("fld_ca_status", "fld_ca_plan_progress")
    if not set(required) <= set(plan.query.field_ids):
        raise ValueError("公司行动 QueryIR 没有公开构造真实版本时钟所需字段")

    physical_codes = {code: code for code in instrument_ids}
    if asset_class == "cn_etf":
        for code in instrument_ids:
            bare = code.split(".", 1)[0]
            if bare.startswith(("1", "5")) and canonical_cn_etf_instrument_id(bare) == code:
                physical_codes[bare] = code

    def code_filters(codes) -> tuple[DatasetFilter, ...]:
        values = tuple(sorted(codes if asset_class == "cn_stock" else {
            source for code in codes for source in (code, code.split(".", 1)[0])
        }))
        return (DatasetFilter(
            role["code"], "eq" if len(values) == 1 else "in",
            values[0] if len(values) == 1 else values,
        ),)

    batch_size = min(8_192, dataset.max_batch_rows)
    scan_fields = temporal.required_scan_fields
    schema = pa.schema([dataset.schema.field(field) for field in scan_fields])
    facts = (
        row for batch in iter_temporal_source_batches(
            dataset, plan=plan, filters=code_filters(instrument_ids), batch_size=batch_size,
        )
        for row in batch.to_pylist()
    )
    # 同一修订实体可能更正代码。保留整个实体，让正式选择器先选版本再按代码和查询谓词裁剪。
    group_fields = (
        temporal.effective_interval_selector.entity_fields
        if temporal.effective_interval_selector is not None else revision.entity_fields
    )
    groups = []
    groups_by_code = {code: [] for code in instrument_ids}
    retained_bytes = 0
    for _entity, rows in groupby(facts, key=lambda row: tuple(row[field] for field in group_fields)):
        versions = tuple(rows)
        codes = {physical_codes.get(row[role["code"]]) for row in versions} - {None}
        if not codes:
            continue
        retained_bytes += sum(getsizeof(row) + sum(map(getsizeof, row.values())) for row in versions)
        if retained_bytes > max_bytes:
            raise SnapshotIntegrityError("批内完整时态历史超过节点分配的内存预算")
        group_index = len(groups)
        groups.append(versions)
        for code in codes:
            groups_by_code[code].append(group_index)

    sessions = tuple(sorted(set(trading_sessions)))
    source_versions: dict[tuple[str, str], list[dict[str, object]]] = {}
    source_effective_dates: dict[tuple[str, str], set[date]] = {}
    version_visible_at: dict[tuple[tuple[str, str], datetime], datetime] = {}
    # 带行数上限的 QueryIR 沿用原有的每 128 标的选择范围。
    selection_scope = (
        {} if plan.query.limit is None else
        {code: index // 128 for index, code in enumerate(instrument_ids)}
    )
    selection_times: dict[tuple[datetime, int], set[str]] = {}
    for row in (row for group in groups for row in group):
        code = physical_codes.get(row[role["code"]])
        if code is None:
            continue
        initial_listing_date = initial_listing_dates.get(code)
        effective_date = adjustment_source_date(row[role["effective"]], role["effective"])
        if (
            initial_listing_date is not None
            and effective_date <= initial_listing_date
            and row["fld_ca_status"] in (None, 0)
            and row["fld_ca_plan_progress"] == "实施方案"
        ):
            raise ValueError("IPO 归一化原点不支持上市前或上市当日生效的公司行动")
        effective_at = datetime.combine(
            effective_date,
            time(9, 31),
            _ZONE,
        )
        source_id = (code, str(row[role["id"]]))
        source_effective_dates.setdefault(source_id, set()).add(effective_date)
        if not applicable_start <= effective_at < applicable_end:
            continue
        source_versions.setdefault(source_id, []).append(row)
        publication = adjustment_source_date(row[role["publication"]], role["publication"])
        visible_at = _announcement_clock(
            sessions, publication, has_market_calendar=has_market_calendar,
            missing_next="公司行动缺少公告后的下一真实交易日",
            incomplete_calendar="公司行动公告区间缺少完整市场日历，请绑定覆盖公告日的 trading_calendar_request_id",
        )
        added = adjustment_source_datetime(row[role["added"]])
        revised = adjustment_source_datetime(row[role["revised"]])
        if asset_class == "cn_etf":
            visible_at = max(visible_at, added, revised)
        version_visible_at[source_id, revised] = visible_at
        if visible_at <= as_of:
            selection_times.setdefault((visible_at, selection_scope.get(code, 0)), set()).add(code)

    for source_id, rows in source_versions.items():
        ordered = sorted(
            rows,
            key=lambda row: adjustment_source_datetime(row[role["revised"]]),
        )
        first = ordered[0]
        first_added = adjustment_source_datetime(first[role["added"]])
        first_revised = adjustment_source_datetime(first[role["revised"]])
        effective_dates = source_effective_dates[source_id]
        if len(effective_dates) != 1:
            raise ValueError(
                "公司行动历史修订改变生效日，无法安全重放: "
                f"action_id={source_id}"
            )
        effective_at = datetime.combine(next(iter(effective_dates)), time(9, 31), _ZONE)
        # 生效前已可见的实施版本足以计算该次除权；生效后的更正仍须保留此前版本。
        if asset_class == "cn_etf" and first_revised > first_added and version_visible_at[source_id, first_revised] > effective_at:
            raise ValueError(
                "公司行动当前源缺少研究窗口内可还原的修订前版本: "
                f"action_id={source_id}"
            )

    group_batches = tuple(pa.RecordBatch.from_pylist(list(group), schema=schema) for group in groups)
    selected_history: dict[tuple[str, str], dict[str, tuple[datetime, dict[str, object]]]] = {}
    for (selection_at, _scope), codes in sorted(selection_times.items()):
        filters = code_filters(codes)
        group_indexes = sorted({index for code in codes for index in groups_by_code[code]})
        scoped = _TemporalBatch(dataset, pa.Table.from_batches(
            [group_batches[index] for index in group_indexes], schema=schema,
        ))
        selected = (
            dict(row)
            for batch in scoped.iter_batches_at(
                plan=plan, consumer_time=selection_at,
                columns=tuple(plan.query.field_ids), filters=filters,
                batch_size=batch_size,
            )
            for row in batch.to_pylist()
        )
        for row in selected:
            code = physical_codes.get(row.get(role["code"]))
            if code not in codes:
                continue
            effective_date = adjustment_source_date(row[role["effective"]], role["effective"])
            effective_at = datetime.combine(
                effective_date,
                time(9, 31),
                _ZONE,
            )
            if not applicable_start <= effective_at < applicable_end:
                continue
            source_id = (code, str(row[role["id"]]))
            # 供应商 DECIMAL 保留精确十进制，不先转换成二进制浮点数。
            identity = typed_canonical_hash({
                key: value.isoformat() if isinstance(value, date)
                else str(value) if isinstance(value, Decimal) else value
                for key, value in row.items()
            })
            selected_history.setdefault(source_id, {}).setdefault(
                identity,
                (selection_at, dict(row)),
            )

    missing = sorted(set(source_versions) - set(selected_history))
    if missing:
        raise ValueError(
            "公司行动在研究时钟前没有可选择的历史版本: "
            f"action_ids={missing[:5]}"
        )
    normalized = {code: [] for code in instrument_ids}
    for source_id, versions in sorted(selected_history.items()):
        for revision_number, (_visible_at, row) in enumerate(
            sorted(versions.values(), key=lambda item: item[0]),
            start=1,
        ):
            row["__revision"] = revision_number
            normalized[source_id[0]].append(row)
    return {code: tuple(rows) for code, rows in normalized.items()}


def actions_in_applicable_range(
    actions: tuple[CorporateAction, ...],
    *,
    applicable_start: datetime,
    applicable_end: datetime,
    opening_time: time = time(9, 31),
) -> tuple[tuple[CorporateAction, ...], dict[date, datetime]]:
    effective_by_action = {
        item.action_hash: datetime.combine(
            item.effective_date,
            opening_time,
            _ZONE,
        )
        for item in actions
    }
    selected = tuple(
        item
        for item in actions
        if applicable_start
        <= effective_by_action[item.action_hash]
        < applicable_end
    )
    return selected, {
        item.effective_date: effective_by_action[item.action_hash]
        for item in selected
    }


__all__ = [
    "MINUTE_ADJUSTMENT_MANIFEST_VERSION",
    "MinuteAdjustmentManifest",
    "MinuteAdjustmentStream",
    "build_adjustment_factor_snapshot",
    "execute_minute_adjustment",
    "require_minute_price_mode",
    "rebase_pre_window",
    "round_ex_reference_price",
]
