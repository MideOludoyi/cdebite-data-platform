"""Choose the extraction window for an orchestrated run."""

from datetime import UTC, datetime, timedelta

# Re-read the previous day so updates that arrive late still reach a batch.
LOOKBACK = timedelta(days=1)


def utc_text(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc(value: str) -> datetime:
    """Accept only an explicit UTC time, such as 2026-10-01T00:00:00Z."""
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() != timedelta(0):
        raise ValueError(f"{value} is not an explicit UTC time")
    return parsed.astimezone(UTC)


def plan_window(
    start: str | None,
    end: str | None,
    interval_start: datetime | None,
    interval_end: datetime | None,
    lookback: timedelta = LOOKBACK,
) -> dict[str, str]:
    """Use a requested window, or the scheduled interval widened by the lookback."""
    if start or end:
        if not (start and end):
            raise ValueError("Give both start and end, or neither")
        first, last = parse_utc(start), parse_utc(end)
    elif interval_start is None or interval_end is None:
        raise ValueError("A run without a data interval needs start and end")
    else:
        first, last = interval_start - lookback, interval_end
    if first >= last:
        raise ValueError("The window must end after it starts")
    return {"start": utc_text(first), "end": utc_text(last)}
