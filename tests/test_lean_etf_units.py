"""ETF价格三位精度与人民币现金分单位分开传递。"""
import pyarrow as pa

from research_pipeline.runtime.lean.inputs import _convert_bar_batch
from test_lean_strategy_inputs import bar, A


def test_three_decimal_price_half_up_is_not_cash_rounding():
    batch = pa.RecordBatch.from_pylist([bar()])
    for name in ("open", "high", "low", "close"):
        batch = batch.set_column(batch.schema.get_field_index(name), name, pa.repeat(1.2345, batch.num_rows))
    converted = _convert_bar_batch(batch, [A.instrument_id], price_scale=3)
    assert converted["close_units"].to_pylist() == [1235] * converted.num_rows
