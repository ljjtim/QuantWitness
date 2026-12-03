from __future__ import annotations

from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

from research_pipeline.research.statistics import StatisticsError, newey_west_mean


def test_newey_west_matches_manual_bartlett_variance() -> None:
    values = np.asarray([0.1, -0.2, 0.3, 0.4, -0.1, 0.2])
    result = newey_west_mean(values, lag=1)
    centered = values - values.mean()
    gamma0 = centered @ centered / len(values)
    gamma1 = centered[1:] @ centered[:-1] / len(values)
    expected = np.sqrt((gamma0 + gamma1) / len(values))
    assert result.standard_error == pytest.approx(expected)
    assert dict(result.parameters)["lag"] == 1
    assert result.sample_size == len(values)


def test_hac_rejects_constant_nan_and_invalid_lag() -> None:
    with pytest.raises(StatisticsError, match="常数"):
        newey_west_mean([1.0, 1.0, 1.0], lag=1)
    with pytest.raises(StatisticsError, match="有限"):
        newey_west_mean([1.0, np.nan, 2.0], lag=1)
    with pytest.raises(StatisticsError, match="lag"):
        newey_west_mean([1.0, 2.0, 3.0], lag=3)
