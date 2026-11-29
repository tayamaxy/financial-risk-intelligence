from datetime import date
from statistics import pvariance

import pytest

from financial_risk.eda import chronological_boundaries, decompose_variance


def test_chronological_boundaries_use_inclusive_calendar_day_span():
    assert chronological_boundaries(date(2018, 4, 1), date(2018, 9, 30)) == (
        date(2018, 4, 1),
        date(2018, 8, 7),
        date(2018, 9, 4),
        date(2018, 10, 1),
    )


def test_chronological_boundaries_keep_short_windows_nonempty_after_rounding():
    assert chronological_boundaries(date(2020, 1, 1), date(2020, 1, 5)) == (
        date(2020, 1, 1),
        date(2020, 1, 4),
        date(2020, 1, 5),
        date(2020, 1, 6),
    )


@pytest.mark.parametrize("last_day", [date(2020, 1, 2), date(2019, 12, 31)])
def test_chronological_boundaries_require_nonempty_partitions(last_day):
    with pytest.raises(ValueError, match="three chronological splits"):
        chronological_boundaries(date(2020, 1, 1), last_day)


def test_decompose_variance_weights_unequal_groups_and_includes_singletons():
    components = decompose_variance([(3, 2.0, 8 / 3), (1, 10.0, 0.0)])
    assert components.within_customer == pytest.approx(2)
    assert components.between_customer == pytest.approx(12)
    assert components.within_customer + components.between_customer == pytest.approx(
        pvariance([0, 2, 4, 10])
    )
    assert components.between_customer_share == pytest.approx(12 / 14)


def test_decompose_variance_has_undefined_share_when_total_is_zero():
    components = decompose_variance([(4, 7.0, 0.0), (2, 7.0, 0.0)])
    assert components.within_customer == components.between_customer == 0.0
    assert components.between_customer_share is None


@pytest.mark.parametrize("summaries", [[], [(0, 1.0, 0.0)]])
def test_decompose_variance_requires_observed_customers(summaries):
    with pytest.raises(ValueError, match="positive counts"):
        decompose_variance(summaries)
