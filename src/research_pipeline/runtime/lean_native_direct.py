"""C# Py.Import 契约入口，将原生数据游标交给 LEAN。"""

import math
from datetime import date, datetime
from decimal import Decimal
from itertools import islice
from pathlib import Path
from zoneinfo import ZoneInfo

from research_pipeline.data_plane.verification_lifecycle import (
    activate_artifact_verification,
)

from .lean.native_data import _at, _binding, _binding_lock, _verification
from .lean.native_data import direct_source as direct_source

_ZONE = ZoneInfo("Asia/Shanghai")
_NET_EPOCH = datetime(1, 1, 1)


def _managed_time(value):
    from System import DateTime, DateTimeKind

    diff = _at(value).astimezone(_ZONE).replace(tzinfo=None) - _NET_EPOCH
    ticks = ((diff.days * 86400 + diff.seconds) * 1_000_000 + diff.microseconds) * 10
    return DateTime(ticks, DateTimeKind.Unspecified)


def _managed_value(value):
    from System import Array, Boolean, Double, Int64, Object, String, UInt64
    from System.Collections.Generic import Dictionary

    if value is None or isinstance(value, str):
        return value
    if type(value) is bool:
        return Boolean(value)
    if isinstance(value, int):
        return UInt64(value) if value >= 1 << 63 else Int64(value)
    if isinstance(value, float) and math.isfinite(value):
        return Double(value)
    if isinstance(value, (Decimal, date)):
        return value.isoformat() if isinstance(value, date) else str(value)
    if isinstance(value, (list, tuple)):
        return Array[Object]([_managed_value(item) for item in value])
    if isinstance(value, dict):
        result = Dictionary[String, Object]()
        for name, item in value.items():
            result.Add(name, _managed_value(item))
        return result
    raise ValueError(f"原生数据字段值类型或范围无效：{type(value).__name__}")


class _Cursor:
    def __init__(self, binding, request, symbol, universe, verification):
        self._verification = verification
        self._binding_id = binding.declaration["binding_id"]
        self._rows = binding.rows(request)
        self._page_size = (binding.history_page_size if request["purpose"] in {"history", "seed"}
                           else binding.page_size)
        self._symbol = symbol
        self._universe = universe
        self._symbols = {}
        self._field_names = {}

    def next_page(self):
        with activate_artifact_verification(self._verification):
            return self._next_page()

    def _next_page(self):
        from QuantConnect import SecurityType, Symbol
        from QuantConnect.Data import BaseData
        from QuantWitness.Lean.China import DailyOpenBar
        from QuantWitness.LeanInput import ResearchData, ResearchTradeBar
        from System import Array, Object, String
        from System import Decimal as NetDecimal
        from System.Collections.Generic import List
        from System.Globalization import CultureInfo, NumberStyles

        result = List[BaseData]()
        for row in islice(self._rows, self._page_size):
            symbol = self._symbol
            available = _managed_time(row["available_at"])
            if "values" in row:
                if self._universe:
                    code = row["symbol"]
                    symbol = self._symbols.get(code)
                    if symbol is None:
                        symbol = Symbol.Create(code.split(".")[0], SecurityType.Equity, "jqchina")
                        self._symbols[code] = symbol
                data = ResearchData()
                data.Symbol = symbol
                data.Time = available
                data.BindingId = self._binding_id
                data.ObservationTime = _managed_time(row["time"])
                data.ObservationEndTime = _managed_time(row["end_time"])
                fields = row["values"]
                layout = tuple(fields)
                names = self._field_names.get(layout)
                if names is None:
                    names = Array[String](layout)
                    self._field_names[layout] = names
                data.SetTypedFields(names, Array[Object]([_managed_value(value) for value in fields.values()]))
            elif row.get("execution_open"):
                data = DailyOpenBar(available, symbol,
                    NetDecimal.Parse(str(row["open"]), NumberStyles.Float, CultureInfo.InvariantCulture))
            else:
                values = [NetDecimal.Parse(str(row[name]), NumberStyles.Float, CultureInfo.InvariantCulture)
                          for name in ("open", "high", "low", "close", "volume")]
                data = ResearchTradeBar(_managed_time(row["time"]), _managed_time(row["end_time"]),
                                        available, symbol, *values)
            result.Add(data)
        return result

    def close(self):
        with activate_artifact_verification(self._verification):
            self._rows.close()


def open_cursor(path, binding_id, code, start_at, end_at, consumer_time, purpose, symbol, universe):
    from research_pipeline.platform.lean_runtime import register_pit_shutdown

    register_pit_shutdown()
    # History 与订阅可同时发起首次请求；每个绑定的目标索引只构建一次。
    with _binding_lock:
        binding = _binding(path, binding_id)
    return _Cursor(binding, dict(symbol=code, start_at=start_at, end_at=end_at,
                                                   consumer_time=consumer_time, purpose=purpose), symbol, universe, _verification(str(Path(path).parent)))
