from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

from research_pipeline.domain import (
    InstrumentKey,
    PortfolioTarget,
    PortfolioTargetEntry,
)


TZ = ZoneInfo("Asia/Shanghai")
DECISION = datetime(2024, 1, 2, 9, 25, tzinfo=TZ)
HASH_A = "a" * 64


def _stock(code: str = "000001.XSHE", *, currency: str = "CNY") -> InstrumentKey:
    return InstrumentKey(code, "cn_stock", code.rpartition(".")[2], currency, "stock")


def test_contract_codec_and_hash_are_stable() -> None:
    instrument = _stock()
    target = PortfolioTarget(
        DECISION,
        "weight",
        (PortfolioTargetEntry(instrument, "weight", 0.8),),
        "CNY",
        0.2,
        False,
        1.0,
        (HASH_A,),
    )

    assert InstrumentKey.from_dict(instrument.to_dict()) == instrument
    assert PortfolioTarget.from_dict(target.to_dict()) == target
    assert PortfolioTarget.from_dict(target.to_dict()).target_hash == target.target_hash
