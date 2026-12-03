"""C# Py.Import 契约入口，按冻结来源交付单个交易日。"""

from .lean.market_io import _financial_day_reader


def read_day(manifest, day):
    from QuantWitness.LeanInput import FinancialFutureRule, FinancialSettlement
    from System import DateOnly, DateTimeOffset, Decimal
    from System.Collections.Generic import List
    from System.Globalization import CultureInfo

    bars, raw_rules, raw_settlements, bars_seconds, rules_seconds = _financial_day_reader(manifest).read(day)
    invariant = CultureInfo.InvariantCulture
    rules = List[FinancialFutureRule]()
    for row in raw_rules:
        p = row["parameters"]
        rules.Add(FinancialFutureRule(row["instrument_id"], DateOnly.Parse(row["effective_from"], invariant),
            DateOnly.Parse(row["effective_to"], invariant), DateTimeOffset.Parse(row["available_at"], invariant).UtcDateTime,
            p["long_margin_ppm"], p["short_margin_ppm"], p["open_fee_per_contract_units"], p["open_fee_rate_ppm"],
            p["close_fee_per_contract_units"], p["close_fee_rate_ppm"], p["close_today_fee_per_contract_units"],
            p["close_today_fee_rate_ppm"], Decimal.Parse(p["lower_limit"], invariant),
            Decimal.Parse(p["upper_limit"], invariant), p["close_priority"], row["source_ref"]))
    settlements = List[FinancialSettlement]()
    for row in raw_settlements:
        settlements.Add(FinancialSettlement(row["instrument_id"], DateOnly.Parse(row["trading_date"], invariant),
            Decimal.Parse(row["price"], invariant), DateTimeOffset.Parse(row["available_at"], invariant).UtcDateTime,
            row["source_ref"]))
    return bars, rules, settlements, bars_seconds, rules_seconds
