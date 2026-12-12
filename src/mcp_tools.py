"""XTracker MCP tools. HTTP keeps its original CSV representations."""

import asyncio
import csv
import os
from collections.abc import Callable
from datetime import datetime, timezone
from functools import wraps
from typing import Annotated, Literal

import pandas as pd
from pydantic import Field

from src import download_polymarket as pm, sanitize
from src.mcp_contract import (
    CLOCK_ONLY, WRITES_FILES, CsvFile, EmptyHistory, Hour, Result, Snapshot, Timestamp,
    Weekday, Window, XTrackerMCP, export_csv, read_rows,
)
from src.storage import data_lock

mcp = XTrackerMCP(
    name="xtracker-mcp",
    instructions=(
        "These tools use @elonmusk posts stored from Polymarket XTracker. History may have gaps and include replies. "
        "Counts do not establish market eligibility. "
        "Daily, weekly, 15-minute and post timestamp tools return only a CSV path and metadata. "
        "Analyze the file locally and report a summary. Avoid printing the entire CSV. "
        "Use latest_counts_pm for the overlapping Tuesday and Friday windows. Never sum them. "
        "utc=true (default) selects UTC. utc=false selects US Eastern time (America/New_York). "
        "This affects grouping by hour, date and weekday, and the daily average. Otherwise it only changes display. "
        "Weekly and latest windows always start at noon in New York. "
        "Data calls run one at a time and reuse files under five minutes old. Refreshes fetch posts from XTracker, "
        "append new IDs and rewrite caches. updated_at is the cache file's write time. "
        "For isError=true, read code, message and retryable in the JSON text. Correct invalid_arguments, "
        "retry storage_busy or upstream_error later, "
        "and investigate data_error or storage_error."
    ),
)

_ZONE_CHOICE = "Use UTC (true, default) or US Eastern time (false, America/New_York). "
Calendar = Annotated[bool, Field(
    title="Group in UTC",
    description=_ZONE_CHOICE + "Group posts by the clock and calendar in that time zone. Counts can change.",
)]
DayCalendar = Annotated[bool, Field(
    title="Count days in UTC",
    description=_ZONE_CHOICE + "The number of calendar days from the first post through today can change.",
)]
WindowDisplay = Annotated[bool, Field(
    title="Display times in UTC",
    description=_ZONE_CHOICE + "Only the display changes. Counts always use noon in New York as the boundary.",
)]
Display = Annotated[bool, Field(
    title="Display times in UTC",
    description=_ZONE_CHOICE + "Only the display changes. The timestamps represent the same instants.",
)]
Anchor = Annotated[int, Field(
    ge=0, le=6,
    description="Start weeks at noon in New York on this weekday. Monday=0, Tuesday=1, Friday=4 (default), Sunday=6.",
)]
Cache = Literal["clean", "full", "recent"]


def _data_tool[**P, R](func: Callable[P, R]) -> Callable[P, R]:
    """Run each complete data tool in one worker, including its final CSV writes."""
    locked = data_lock()(func)

    @wraps(func)
    async def run(*args: P.args, **kwargs: P.kwargs) -> R:
        return await asyncio.to_thread(locked, *args, **kwargs)

    mcp.add_tool(run, annotations=WRITES_FILES)
    return locked


def _snapshot(path: str, utc: bool) -> Snapshot:
    zone = timezone.utc if utc else sanitize.ET_TZ
    try:
        updated = datetime.fromtimestamp(os.path.getmtime(path), zone).isoformat()
    except FileNotFoundError:
        updated = None
    return Snapshot(source="xtracker", timezone="UTC" if utc else "America/New_York", updated_at=updated)


def _history(utc: bool, cache: Cache = "clean", *, write_15min: bool = True) -> tuple[bytes, Snapshot]:
    clean, full, recent = pm._download_all_pm(write_15min=write_15min)
    raw, path = {
        "clean": (clean, pm.CLEAN_PM_PATH),
        "full": (full, pm.UTC_PM_PATH),
        "recent": (recent, pm.CC_PM_PATH),
    }[cache]
    # Check the whole selected cache before aggregating or exporting. A corrupt row
    # must not silently disappear from counts or become a successful NaT cutoff.
    rows = csv.reader(raw.decode().splitlines(), strict=True)
    if next(rows, None) != ["timestamp"]:
        raise ValueError("Invalid timestamp cache header")
    for (timestamp,) in rows:
        if datetime.fromisoformat(timestamp).tzinfo is None:
            raise ValueError("Missing timezone offset")
    return raw, _snapshot(path, utc)


def _first_post(raw: bytes) -> datetime:
    first = sanitize.get_first_tweet_timestamp(raw)
    if pd.isna(first):
        raise EmptyHistory
    return first


def _column(base: str, utc: bool) -> str:
    return f"{base}_{'utc' if utc else 'et'}"


@_data_tool
def tweets_by_hour_grouped_pm(utc: Calendar = True) -> Result[list[Hour]]:
    """Compare the 24 hours of the day across all dates in UTC (default) or New York time (utc=false).
    For each hour, avg is the mean count per day from the first post through today, including empty
    and partial days. normalized is that hour's share of all posts. Writes the hourly CSV."""
    raw, info = _history(utc)
    data = sanitize.process_by_hour(raw, use_utc=utc)
    rows = read_rows(data, ("hour", "total_count", "avg", "normalized"))
    return Result[list[Hour]](result=[Hour(**row) for row in rows], **info.model_dump())


@_data_tool
def tweets_by_date_grouped_pm(utc: Calendar = True) -> CsvFile:
    """Return the CSV path and metadata for daily post counts from the first stored date through today.
    Includes empty days and the current partial day. Days start at midnight UTC by default.
    With utc=false they start at midnight in New York, which can change daily totals."""
    raw, info = _history(utc)
    data = sanitize.process_by_date(raw, use_utc=utc)
    return export_csv(data, info, key="date", column=_column("date_start", utc))


@_data_tool
def tweets_by_weekday_grouped_pm(utc: Calendar = True) -> Result[list[Weekday]]:
    """Compare Monday through Sunday in UTC (default) or New York time (utc=false). For each weekday,
    avg is the mean count on that weekday from the first post through today, including empty and
    partial days. normalized is that weekday's share of all posts. Writes the weekday CSV."""
    raw, info = _history(utc)
    data = sanitize.process_by_weekday(raw, use_utc=utc)
    rows = read_rows(data, ("day", "total_count", "avg", "normalized"))
    return Result[list[Weekday]](result=[Weekday(**row) for row in rows], **info.model_dump())


@_data_tool
def tweets_by_week_grouped_pm(anchor: Anchor = 4, utc: WindowDisplay = True) -> CsvFile:
    """Return the CSV path and metadata for weekly counts. Weeks start at noon in New York on the
    chosen weekday (default Friday). Noon is 16:00 UTC during daylight saving time and 17:00 UTC
    during standard time. utc=false only changes the displayed times. Skips the initial partial
    week and fills gaps with zeros through the week in progress."""
    raw, info = _history(utc)
    data = sanitize.process_by_week(raw, anchor_weekday=anchor, use_utc=utc)
    return export_csv(data, info, key=f"week_{anchor}", column=_column("week_start", utc))


@_data_tool
def latest_counts_pm(utc: WindowDisplay = True) -> Result[list[Window]]:
    """Count posts through now from the most recent Tuesday and Friday at noon in New York.
    Select by weekday. The windows overlap, so never sum the counts. Noon is 16:00 UTC during
    daylight saving time and 17:00 UTC during standard time. utc=false only changes the displayed
    times. Writes the summary and seven weekly UTC CSVs."""
    raw, info = _history(utc)
    data = sanitize.process_last_tue_fri_counts_with_weekly_refresh(raw, use_utc=utc)
    column = _column("window_start", utc)
    rows = read_rows(data, ("weekday", column, "total_count"))
    windows = [
        Window(weekday=r["weekday"], window_start=r[column], total_count=int(r["total_count"]))
        for r in rows
    ]
    return Result[list[Window]](result=windows, **info.model_dump())


@_data_tool
def tweets_by_15min_grouped_pm(utc: Display = True) -> CsvFile:
    """Return the CSV path and metadata for 15-minute counts from the first post through the current
    partial interval. Empty intervals count as zero. utc=false shows the same intervals and counts
    in New York time. Offsets distinguish the repeated hour when clocks go back. Writes both zones' CSVs."""
    raw, info = _history(utc, write_15min=False)
    data = sanitize.process_by_15min(raw, use_utc=utc)
    return export_csv(data, info, key="15min", column=_column("15m_bucket_start", utc))


@_data_tool
def total_tweet_count_pm() -> Result[int]:
    """Count all stored posts, including historical backfills. The total is independent of time zone.
    For counts since Tuesday or Friday noon in New York, use latest_counts_pm."""
    raw, info = _history(True)
    return Result[int](result=sanitize.count_tweets(raw), **info.model_dump())


@_data_tool
def avg_tweets_per_day_pm(utc: DayCalendar = True) -> Result[float]:
    """Get the mean post count per calendar day from the first post through today, including empty
    and partial days. Days start at midnight UTC by default. utc=false uses midnight in New York,
    which can change the average. Returns zero for empty history."""
    raw, info = _history(utc)
    return Result[float](result=sanitize.get_average_tweets_per_day(raw, use_utc=utc), **info.model_dump())


@_data_tool
def iso_first_tweet_date_pm(utc: Display = True) -> Result[Timestamp]:
    """Get the earliest stored post's ISO 8601 timestamp in UTC by default or New York time with
    utc=false. Older backfills can move this date earlier. Empty history returns no_data."""
    raw, info = _history(utc)
    value = _first_post(raw).astimezone(timezone.utc if utc else sanitize.ET_TZ).isoformat()
    return Result[Timestamp](result=value, **info.model_dump())


@mcp.tool(annotations=CLOCK_ONLY)
def iso_time_now_pm(utc: Display = True) -> Timestamp:
    """Read the server clock in UTC (+00:00) by default or New York time (-04:00 or -05:00) with
    utc=false. Returns an ISO 8601 timestamp. No network request or file writes."""
    return pm.get_time_now_pm(use_utc=utc)


@_data_tool
def data_timespan_pm() -> Result[int]:
    """Get whole seconds elapsed from the earliest stored post to the current server time,
    including any gaps in coverage. Empty history returns no_data."""
    raw, info = _history(True)
    seconds = int((datetime.now(timezone.utc) - _first_post(raw)).total_seconds())
    return Result[int](result=seconds, **info.model_dump())


@_data_tool
def utc_csv_bytes_pm(utc: Display = True) -> CsvFile:
    """Return the CSV path and metadata for all stored post times, ordered oldest to newest.
    Each post has one ISO 8601 timestamp with millisecond precision. Preserves duplicates.
    UTC is the default. utc=false shows New York time."""
    raw, info = _history(utc, "full")
    return export_csv(sanitize.timestamp_export(raw, use_utc=utc), info, key="full", column="timestamp")


@_data_tool
def cc_csv_bytes_pm(utc: Display = True) -> CsvFile:
    """Return the CSV path and metadata for recent post times, one ISO 8601 timestamp per post.
    The cutoff is six calendar months before the cache refresh in New York time. Preserves
    milliseconds and duplicates. utc=false displays the same posts in New York time."""
    raw, info = _history(utc, "recent")
    return export_csv(sanitize.timestamp_export(raw, use_utc=utc), info, key="recent", column="timestamp")
