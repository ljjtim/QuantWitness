"""本地 LEAN 项目结果的表、支持文件和正式输出绑定。"""

import re
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import lru_cache
from pathlib import PurePosixPath
from types import MappingProxyType

from .errors import MainlineError, StrategyProtocolError

_TYPE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*$")


@dataclass(frozen=True, kw_only=True)
class LeanAlgorithm:
    language: str
    entry_file: str
    type_name: str

    def __post_init__(self):
        _require_algorithm(self.language in {"Python", "CSharp"}, "原生算法语言须为Python或CSharp")
        _require_algorithm(isinstance(self.entry_file, str) and bool(self.entry_file), "算法入口文件不能为空")
        path = PurePosixPath(self.entry_file)
        _require_algorithm(not path.is_absolute() and ".." not in path.parts and ":" not in self.entry_file and "\\" not in self.entry_file
                 and path.as_posix() == self.entry_file, "算法入口须为源码闭包内的相对路径")
        _require_algorithm(path.suffix == (".py" if self.language == "Python" else ".dll"),
                 "Python入口须为.py，CSharp入口须为已构建的.dll")
        _require_algorithm(isinstance(self.type_name, str) and bool(_TYPE_NAME.fullmatch(self.type_name)),
                 "原生算法须声明实际类型名")

    def to_dict(self):
        return asdict(self)


def _require_algorithm(condition, message):
    if not condition:
        raise StrategyProtocolError("lean_native_declaration_invalid", message)


class LeanResultContractError(MainlineError):
    """LEAN正式表绑定不满足共享合同。"""

    error_code = "result_contract_invalid"


LEAN_ARTIFACT_TYPE = "research.lean-simulation.v4"
LEAN_RESULT_VERSION = "research-lean-simulation-v4"
LEAN_SIGNAL_SOURCE_SCHEMA_ID = "research.lean-signal-source.v1"
LEAN_METRICS_SCHEMA_ID = "research.lean.metrics.v2"
LEAN_METRICS_PATH = "lean/metrics"
LEAN_SCHEMA_IDS = MappingProxyType({
    name: f"research.lean.{name}.v4"
    for name in ("orders", "intents", "daily", "trace", "fills", "positions", "account_events", "lifecycle")
})
LEAN_PATHS = MappingProxyType({name: f"lean/{name}" for name in LEAN_SCHEMA_IDS})
LEAN_JSONL_FILES = MappingProxyType({
    name: "strategy-trace.jsonl" if name == "trace" else f"{name}.jsonl"
    for name in LEAN_SCHEMA_IDS
})
LEAN_SUPPORT_PATHS = (
    "lean/strategy-input.json",
    "lean/engine-status.json",
    "lean/launcher-summary.json",
    "lean/account.json",
    "lean/algorithm-state.json",
    "lean/runtime-lock.json",
)


def validate_lean_result_closure(node, result_spec):
    """LEAN 执行表必须完整来自同一策略节点，不能混入其他撮合结果。"""
    expected = set(LEAN_SCHEMA_IDS.values())
    selected = [table for table in result_spec.tables if table.schema_id in expected]
    if len(selected) != len(expected) or {table.schema_id for table in selected} != expected:
        raise LeanResultContractError("LEAN Result 必须恰好封存完整执行表")
    paths = {schema_id: LEAN_PATHS[name] for name, schema_id in LEAN_SCHEMA_IDS.items()}
    for table in selected:
        if (table.source_node_id, table.source_port, table.artifact_type, table.path_prefix) != (
            node.node_id, "simulation", LEAN_ARTIFACT_TYPE, paths[table.schema_id],
        ):
            raise LeanResultContractError("LEAN Result 表必须绑定同一策略节点、simulation 端口及正式路径")
    for table in result_spec.tables:
        if table.schema_id == LEAN_METRICS_SCHEMA_ID:
            if (table.source_node_id, table.source_port, table.artifact_type, table.path_prefix) != (
                node.node_id, "simulation", LEAN_ARTIFACT_TYPE, LEAN_METRICS_PATH,
            ):
                raise LeanResultContractError("LEAN正式指标必须绑定同一策略节点及指标路径")
            continue
        if table.schema_id.startswith("research.lean.") and table.schema_id not in expected:
            raise LeanResultContractError("LEAN Result schema 版本不受支持")
        if table.source_node_id == node.node_id and table.source_port == "simulation" and table.schema_id not in expected:
            raise LeanResultContractError("LEAN simulation 端口不能混入其他结果合同")
    signal_bindings = [binding for binding in node.inputs if binding.input_port == "signals"]
    source_tables = [table for table in result_spec.tables if table.schema_id == LEAN_SIGNAL_SOURCE_SCHEMA_ID]
    if signal_bindings:
        if len(signal_bindings) != 1 or len(source_tables) != 1:
            raise LeanResultContractError("LEAN signals必须封存唯一正式Feature producer源表")
        binding, table = signal_bindings[0], source_tables[0]
        if (table.source_node_id, table.source_port, table.artifact_type, table.path_prefix) != (
            binding.source_node_id, binding.source_output_port, "research.feature-set.v1", binding.source_output_port,
        ):
            raise LeanResultContractError("LEAN signals源表未绑定实际Feature producer")
    elif source_tables:
        raise LeanResultContractError("未绑定signals的LEAN节点不能封存signals源表")


@lru_cache(maxsize=1)
def _arrow_bundle():
    import pyarrow as pa

    text = pa.string()
    integer = pa.int64()
    boolean = pa.bool_()
    date_type = pa.date32()
    time_type = pa.timestamp("ns", tz="UTC")
    # .NET Decimal 的整数最多 29 位，除法结果可以带 28 位小数。
    decimal_type = pa.decimal256(57, 28)
    # 费用及实际成交腿的已实现盈亏以分落账，现货分红来源采用每股微元。
    cents = pa.decimal128(38, 2)
    cash = pa.decimal128(38, 6)
    price = pa.decimal128(38, 9)
    float_type = pa.float64()

    def _fields(*groups):
        return [pa.field(name, dtype) for dtype, names in groups for name in names.split()]

    money = pa.struct(_fields((integer, "units scale"), (text, "currency")))
    instrument = pa.struct(_fields(
        (text, "instrument_id asset_class venue currency contract_kind contract_version"),
    ))
    mark = pa.struct(_fields(
        (text, "instrument_id source source_ref"),
        (decimal_type, "price"),
        (time_type, "price_source_at price_available_at"),
        (boolean, "is_current_session is_current_session_close"),
        (date_type, "delisted_date"),
    ))
    position_fields = _fields(
        (text, "account_id instrument_id direction bucket mark_source"),
        (integer, "event_sequence price_scale"),
        (integer, "quantity reserved_quantity sellable_quantity locked_bonus_quantity"),
        (decimal_type, "price cost base_price multiplier unrealized_pnl average_price"),
        (date_type, "trading_date"),
        (time_type, "at valuation_at"),
    )
    account_fields = _fields(
        (text, "account_id asset_class equity_semantics"),
        (integer, "event_sequence"),
        (date_type, "trading_date"),
        (time_type, "valuation_at"),
        (cash, "cash"),
        (decimal_type, "equity additional_equity unrealized_pnl margin frozen_funds available_funds"),
        (pa.map_(text, date_type), "settled_through"),
        (pa.list_(mark), "valuation_marks"),
    )
    intent = pa.struct(_fields(
        (text, "intent_id kind side weight order_type time_in_force funds_policy price_input_id order_id position_effect"),
        (instrument, "instrument"),
        (integer, "quantity"),
        (money, "amount limit_price protection_price"),
    ))
    share_receivable = pa.struct(_fields(
        (text, "action_id share_settlement_policy source_ref"),
        (integer, "revision quantity"),
        (instrument, "instrument"),
        (money, "value"),
        (time_type, "sellable_at available_at source_shares_arrival_at"),
    ))
    trace_payload = pa.struct(_fields(
        (text, "algorithm_type algorithm_language engine_status status fee_currency message request_type request_status "
                "tag order_type response_error_code response_message"),
        (integer, "order_id event_id open_orders"),
        (time_type, "request_at"),
        (decimal_type, "quantity limit_price stop_price"),
        (price, "price"),
        (cents, "fee"),
        (boolean, "response_is_error"),
    ))
    lifecycle_detail = pa.struct(_fields(
        (text, "instrument_id plan_id old_instrument_id new_instrument_id direction source_ref"),
        (integer, "order_id"),
        (decimal_type, "amount price available_funds"),
        (integer, "quantity closed opened"),
        (date_type, "trading_date"),
        (time_type, "available_at"),
    ))
    schemas = {
        "orders": pa.schema(_fields(
            (text, "account_id instrument_id status order_type time_in_force tag message position_effect direction roll_plan_id"),
            (integer, "event_sequence order_event_count order_id event_id"),
            (time_type, "submitted_at at"),
            (date_type, "trading_date"),
            (decimal_type, "order_quantity limit_price stop_price budget_cny remaining_quantity"),
            (cash, "cash"),
            (price, "price"),
            (integer, "quantity holding"),
            (cents, "fee"),
            (boolean, "risk_order"),
        )),
        "intents": pa.schema(_fields(
            (time_type, "at"),
            (integer, "event_sequence order_id"),
            (intent, "intent"),
            (integer, "requested_quantity submitted_quantity"),
            (decimal_type, "budget_cny"),
            (text, "skip_reason"),
        )),
        "daily": pa.schema(account_fields + _fields(
            (date_type, "date"),
            (integer, "rows active_orders"),
            (boolean, "session_complete"),
            (float_type, "day_wall_seconds"),
            (pa.list_(pa.struct(position_fields)), "positions"),
        )),
        "trace": pa.schema(_fields(
            (integer, "event_seq"),
            (text, "kind"),
            (time_type, "at"),
            (trace_payload, "payload"),
        )),
        "fills": pa.schema(_fields(
            (text, "account_id fill_id leg_id instrument_id direction bucket position_effect rule_reference roll_plan_id "
                    "fee_currency status"),
            (integer, "event_sequence order_id event_id price_scale"),
            (time_type, "at available_at"),
            (date_type, "trading_date"),
            (integer, "quantity"),
            (price, "price"),
            (decimal_type, "multiplier"),
            (cents, "fee realized_pnl"),
            (boolean, "risk_order"),
        )),
        "positions": pa.schema(position_fields),
        "account_events": pa.schema(account_fields + _fields(
            (text, "reason"),
            (time_type, "at available_at"),
            (boolean, "risk_active"),
            (pa.list_(share_receivable), "share_receivables"),
        )),
        "lifecycle": pa.schema(_fields(
            (text, "account_id instrument_id kind action_id phase"),
            (integer, "event_sequence revision"),
            (date_type, "trading_date"),
            (time_type, "at available_at"),
            (integer, "quantity registered_quantity share_delta"),
            (cash, "cash_delta"),
            (mark, "valuation_mark"),
            (lifecycle_detail, "detail"),
        )),
    }
    return pa, time_type, date_type, integer, float_type, schemas


def __getattr__(name: str):
    if name == "LEAN_EXECUTION_SCHEMAS":
        return _arrow_bundle()[5]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


@lru_cache(maxsize=None)
def _field_types(fields):
    return {field.name: field.type for field in fields}


def _encode_record(fields, record, path):
    field_types = _field_types(fields)
    extra = record.keys() - field_types.keys()
    if extra:
        raise ValueError(f"LEAN执行表 {path} 存在未声明字段：{', '.join(sorted(extra))}")
    return {
        name: _encode_value(value, field_types[name], f"{path}.{name}")
        for name, value in record.items()
    }


def _encode_value(value, dtype, path):
    if value is None:
        return None
    pa, time_type, date_type, integer_type, float_type, _ = _arrow_bundle()
    if dtype == time_type:
        import pandas as pd

        timestamp = pd.Timestamp(value)
        if timestamp.tzinfo is None:
            raise ValueError(f"LEAN执行表 {path} 的时间必须带时区")
        return timestamp.value
    if dtype == date_type:
        return date.fromisoformat(value)
    if dtype == integer_type and isinstance(value, Decimal):
        integer = int(value)
        if integer != value:
            raise ValueError(f"LEAN执行表 {path} 的数量必须是整数：{value}")
        return integer
    if pa.types.is_decimal(dtype):
        return Decimal(str(value))
    if pa.types.is_struct(dtype):
        return _encode_record(dtype, value, path)
    if pa.types.is_map(dtype):
        return [(key, _encode_value(item, dtype.item_type, path)) for key, item in value.items()]
    if pa.types.is_list(dtype):
        return [_encode_value(item, dtype.value_type, path) for item in value]
    if dtype == float_type:
        return float(value)
    return value


def encode_lean_execution_row(table, record):
    """转换单条引擎事实，使不同资产和事件变体可写入同一 schema。"""
    return _encode_record(_arrow_bundle()[5][table], record, table)


def _decode_record(fields, record):
    field_types = _field_types(fields)
    return {
        name: _decode_value(value, field_types[name], name)
        for name, value in record.items()
        if value is not None
    }


def _decode_value(value, dtype, name):
    pa, time_type, date_type, _, _, _ = _arrow_bundle()
    if dtype == time_type:
        if name not in {"submitted_at", "request_at"}:
            value = value.tz_convert("Asia/Shanghai")
        return value.isoformat()
    if dtype == date_type:
        return value.isoformat()
    if pa.types.is_struct(dtype):
        return _decode_record(dtype, value)
    if pa.types.is_map(dtype):
        return {key: _decode_value(item, dtype.item_type, name) for key, item in value}
    if pa.types.is_list(dtype):
        return [_decode_value(item, dtype.value_type, name) for item in value]
    return value


def decode_lean_execution_row(table, record):
    """为研究报告还原日期文本与嵌套事实。"""
    decoded = _decode_record(_arrow_bundle()[5][table], record)
    if table == "trace" and "at" in decoded:
        decoded["at"] = record["at"].isoformat()
    return decoded


LEAN_METRIC_VERSION = "2.0.0"

def _number(value, label):
    try:
        number = Decimal(str(value))
    except (ValueError, ArithmeticError) as exc:
        raise ValueError(f"LEAN指标数值无效：{label}") from exc
    if not number.is_finite():
        raise ValueError(f"LEAN指标数值必须有限：{label}")
    return number


def _timestamp(value, label):
    stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError(f"LEAN时间必须带时区：{label}")
    return stamp


def is_lean_futures_row(row):
    return row.get("asset_class") == "cn_future" or row.get("margin") is not None


def lean_research_daily(daily, *, account_events=(), final_account=None):
    """保留原始账户字段，仅为研究收益增加权益与实际估值时间投影。"""
    days = [dict(row) for row in daily]
    if not days:
        return days
    futures = [is_lean_futures_row(row) for row in days]
    if any(futures) and not all(futures):
        raise ValueError("LEAN日终不能混用期货与现货账户")
    if not all(futures):
        if final_account is None or not final_account.get("terminal_observation_at"):
            return days
        at = _timestamp(final_account["valuation_at"], "account.valuation_at")
        if at != _timestamp(final_account["terminal_observation_at"], "account.terminal_observation_at"):
            raise ValueError("LEAN现货终态与冻结观察时点不一致")
        if at <= _timestamp(days[-1]["valuation_at"], "daily.valuation_at"):
            raise ValueError("LEAN现货尾部观察必须晚于最后交易窗口")
        for row in days:
            row["research_equity"] = row["equity"]
            row["research_cash"] = row["cash"]
            row["research_valuation_at"] = row["valuation_at"]
            row["research_equity_semantics"] = "trading_date_equity_with_terminal_delisting_observation"
        days[-1].update(research_equity=final_account["equity"], research_cash=final_account["cash"],
            research_valuation_at=final_account["valuation_at"],
            research_valuation_marks=final_account["valuation_marks"])
        return days
    for row in days:
        row["research_equity"] = row["equity"]
        row["research_margin"] = row["margin"]
        row["research_frozen_funds"] = row["frozen_funds"]
        row["research_available_funds"] = row["available_funds"]
        row["research_settled_through"] = row["settled_through"]
        row["research_valuation_at"] = row["valuation_at"]
        row["research_equity_semantics"] = "trading_date_equity_with_terminal_settlement_tail"
    last = days[-1]
    latest = None
    previous_sequence = None
    for event in account_events:
        sequence = event["event_sequence"]
        if previous_sequence is not None and sequence <= previous_sequence:
            raise ValueError("LEAN账户事件序号必须严格递增")
        previous_sequence = sequence
        if event.get("account_id") != last.get("account_id"):
            raise ValueError("LEAN账户事件与日终账户不一致")
        if event.get("reason") not in {"settlement", "terminal"}:
            continue
        if event.get("trading_date") != last.get("trading_date", last["date"]):
            continue
        stamp = _timestamp(event.get("valuation_at", event["available_at"]), "account_event.valuation_at")
        if stamp >= _timestamp(last["valuation_at"], "daily.valuation_at"):
            latest = event
    if final_account is not None:
        if final_account.get("account_id") != last.get("account_id"):
            raise ValueError("LEAN终态账户与日终账户不一致")
        if final_account.get("trading_date") != last.get("trading_date", last["date"]):
            raise ValueError("LEAN终态账户必须归属末交易日，观察尾段不能增加交易日")
        final_at = _timestamp(final_account["valuation_at"], "account.valuation_at")
        baseline = latest or last
        if final_at < _timestamp(baseline.get("valuation_at", baseline.get("available_at")), "latest.valuation_at"):
            raise ValueError("LEAN终态账户估值时间早于正式账户序列")
        if latest is not None and latest.get("reason") == "terminal" and _number(latest["equity"], "terminal.equity") != _number(final_account["equity"], "account.equity"):
            raise ValueError("LEAN终态账户与terminal事件权益不一致")
        latest = final_account
    if latest is not None:
        last["research_equity"] = latest["equity"]
        for field in ("margin", "frozen_funds", "available_funds"):
            last["research_" + field] = latest[field]
        last["research_settled_through"] = latest["settled_through"]
        last["research_valuation_at"] = latest.get("valuation_at", latest.get("available_at"))
    return days


def lean_trade_totals(dates, orders, *, fills=None, futures=False):
    """期货按交易日归属成交腿，现货沿用原生订单成交事件。"""
    gross = dict.fromkeys(dates, Decimal(0))
    fees_by_day = dict.fromkeys(dates, Decimal(0))
    order_ids, filled_ids, fill_ids, leg_ids = set(), set(), set(), set()
    if futures and fills is None:
        raise ValueError("LEAN期货指标必须提供正式fills表，空表也须显式提供")
    if futures:
        order_ids.update(event["order_id"] for event in orders)
    count = 0
    for event in fills if futures else orders:
        order_ids.add(event["order_id"])
        quantity = _number(event["quantity"], "fill quantity")
        if not futures and quantity == 0:
            continue
        if futures:
            if quantity <= 0 or quantity != quantity.to_integral_value():
                raise ValueError("LEAN期货成交腿数量必须为正整数手")
            if event["leg_id"] in leg_ids:
                raise ValueError("LEAN期货成交腿重复")
            leg_ids.add(event["leg_id"])
            fill_ids.add(event["fill_id"])
            day = str(event["trading_date"])
            multiplier = _number(event["multiplier"], "multiplier")
            if multiplier <= 0:
                raise ValueError("LEAN期货合约乘数必须为正")
        else:
            if event["status"] not in {"Filled", "PartiallyFilled"}:
                raise ValueError("LEAN非成交订单事件带有成交数量")
            day = _timestamp(event["at"], "fill.at").astimezone(timezone(timedelta(hours=8))).date().isoformat()
            multiplier = Decimal(1)
        _timestamp(event["at"], "fill.at")
        if day not in gross:
            raise ValueError("LEAN成交日期超出正式日终样本")
        price, fee = _number(event["price"], "fill price"), _number(event["fee"], "fee")
        if price <= 0 or fee < 0:
            raise ValueError("LEAN成交价格或费用无效")
        gross[day] += abs(quantity) * price * multiplier
        fees_by_day[day] += fee
        filled_ids.add(event["order_id"])
        count += 1
    return {"gross_by_day": gross, "fees_by_day": fees_by_day,
            "fee_total": sum(fees_by_day.values()), "fill_count": len(fill_ids) if futures else count,
            "filled_order_count": len(filled_ids), "order_count": len(order_ids)}
