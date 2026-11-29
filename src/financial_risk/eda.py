"""Calendar and population statistics shared by the transaction EDA."""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta
from math import fsum


def chronological_boundaries(first_day: date, last_day: date) -> tuple[date, ...]:
    """Return four half-open boundaries at 0%, 70%, 85%, and 100% of calendar days.

    The input endpoints are inclusive. Interior offsets are rounded to the
    nearest day, with ties rounded up, and constrained to leave a day per split.
    """
    days = (last_day - first_day).days + 1
    if days < 3:
        raise ValueError("Date range is too short for three chronological splits.")
    train_end = min((70 * days + 50) // 100, days - 2)
    validation_end = max(train_end + 1, min((85 * days + 50) // 100, days - 1))
    return tuple(
        first_day + timedelta(days=offset)
        for offset in (0, train_end, validation_end, days)
    )


@dataclass(frozen=True)
class VarianceComponents:
    within_customer: float
    between_customer: float

    @property
    def between_customer_share(self) -> float | None:
        total = self.within_customer + self.between_customer
        return self.between_customer / total if total else None


def decompose_variance(
    customer_summaries: Iterable[tuple[int, float, float]],
) -> VarianceComponents:
    """Combine (transaction count, mean, population variance) per customer."""
    summaries = list(customer_summaries)
    if not summaries or any(count <= 0 for count, _, _ in summaries):
        raise ValueError("Expected customer summaries with positive counts.")
    total_count = sum(count for count, _, _ in summaries)
    # Center on an observed mean to preserve precision when amounts share an offset.
    origin = summaries[0][1]
    mean_offset = (
        fsum(count * (mean - origin) for count, mean, _ in summaries) / total_count
    )
    within = fsum(count * variance for count, _, variance in summaries) / total_count
    between = (
        fsum(
            count * ((mean - origin) - mean_offset) ** 2 for count, mean, _ in summaries
        )
        / total_count
    )
    return VarianceComponents(within, between)
