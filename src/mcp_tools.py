"""XTracker and Telegram MCP tools. HTTP keeps its original CSV representations."""

import csv
import os
from datetime import datetime, timezone
from typing import Annotated, Literal

import pandas as pd
from pydantic import Field

from src import download_polymarket as pm, download_tg as tg, sanitize
from src.mcp_contract import (
    CLOCK_ONLY, DEFAULT_LIMIT, WRITES_FILES, Bucket, EmptyHistory, Hour, Limit,
    Page, PageCursor, Result, Snapshot, Timestamp, Weekday, Window, XTrackerMCP, history_page, read_rows,
)

mcp = XTrackerMCP(
    name="xtracker-mcp",
    instructions=(
        "Use XTracker for stored @elonmusk posts, latest_counts_pm for current Tuesday/Friday windows, "
        "and Telegram only as a separate fallback. Never add overlapping windows or combine sources. "
        "Stored counts can be incomplete and do not establish market eligibility. "
        "UTC is the default. utc=false selects America/New_York. Market windows stay at noon Eastern. "
        "PM data calls reuse files under five minutes old or fetch XTracker, append new IDs and rewrite caches. "
        "Serialize calls that write files. updated_at is the local file write time. "
        "Pages start with the newest rows in chronological order. Pass next_cursor as cursor for older rows. "
        "For isError=true, read code, message and retryable in the JSON text. Correct invalid_arguments, "
        "restart stale_cursor without a token, retry upstream_error later and investigate data_error or storage_error."
    ),
)

Calendar = Annotated[bool, Field(description="Group by UTC calendar boundaries, or Eastern when false.")]
Display = Annotated[bool, Field(description="Show UTC offsets, or Eastern offsets when false. Same instants.")]
Anchor = Annotated[int, Field(ge=0, le=6, description="Week starts at noon Eastern. Monday=0 through Sunday=6.")]
PostCount = Annotated[int, Field(
    ge=1, le=tg.MAX_POST_COUNT, description="Maximum distinct linked X posts to collect before reply filtering.",
)]
Cache = Literal["clean", "full", "recent"]


def _snapshot(path: str, utc: bool, source: Literal["xtracker", "telegram"] = "xtracker") -> Snapshot:
    zone = timezone.utc if utc else sanitize.ET_TZ
    try:
        updated = datetime.fromtimestamp(os.path.getmtime(path), zone).isoformat()
    except FileNotFoundError:
        updated = None
    return Snapshot(source=source, timezone="UTC" if utc else "America/New_York", updated_at=updated)


def _history(utc: bool, cache: Cache = "clean", *, write_15min: bool = True) -> tuple[bytes, Snapshot]:
    clean, full, recent = pm._download_all_pm(write_15min=write_15min)
    raw, path = {
        "clean": (clean, pm.CLEAN_PM_PATH),
        "full": (full, pm.UTC_PM_PATH),
        "recent": (recent, pm.CC_PM_PATH),
    }[cache]
    # Check the whole selected cache before aggregating or paging. A corrupt row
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


@mcp.tool(annotations=WRITES_FILES)
def tweets_by_hour_grouped_pm(utc: Calendar = True) -> Result[list[Hour]]:
    """Compare all 24 clock hours across stored history. avg divides by inclusive calendar days
    (empty and partial days included). normalized is the share of all posts. Writes the hourly CSV."""
    raw, info = _history(utc)
    data = sanitize.process_by_hour(raw, use_utc=utc)
    rows = read_rows(data, ("hour", "total_count", "avg", "normalized"))
    return Result[list[Hour]](result=[Hour(**row) for row in rows], **info.model_dump())


@mcp.tool(annotations=WRITES_FILES)
def tweets_by_date_grouped_pm(
    utc: Calendar = True, limit: Limit = DEFAULT_LIMIT, cursor: PageCursor = None,
) -> Page[Bucket]:
    """Get daily counts from the first stored date through today, including empty days and
    the current partial day. Buckets start at local midnight. Writes the full daily CSV."""
    raw, info = _history(utc)
    return history_page(
        sanitize.process_by_date(raw, use_utc=utc), info, key="date",
        column=_column("date_start", utc), limit=limit, cursor=cursor,
    )


@mcp.tool(annotations=WRITES_FILES)
def tweets_by_weekday_grouped_pm(utc: Calendar = True) -> Result[list[Weekday]]:
    """Compare Monday through Sunday across stored history. avg divides by occurrences of each
    weekday including empty and partial days. normalized is the share of all posts. Writes the weekday CSV."""
    raw, info = _history(utc)
    data = sanitize.process_by_weekday(raw, use_utc=utc)
    rows = read_rows(data, ("day", "total_count", "avg", "normalized"))
    return Result[list[Weekday]](result=[Weekday(**row) for row in rows], **info.model_dump())


@mcp.tool(annotations=WRITES_FILES)
def tweets_by_week_grouped_pm(
    anchor: Anchor = 4, utc: Display = True, limit: Limit = DEFAULT_LIMIT, cursor: PageCursor = None,
) -> Page[Bucket]:
    """Get weekly post counts for one weekday at noon Eastern (default Friday, Tuesday=1).
    Omits the initial partial week and includes the ongoing week. Writes the full weekly CSV."""
    raw, info = _history(utc)
    data = sanitize.process_by_week(raw, anchor_weekday=anchor, use_utc=utc)
    return history_page(
        data, info, key=f"week/{anchor}", column=_column("week_start", utc), limit=limit, cursor=cursor,
    )


@mcp.tool(annotations=WRITES_FILES)
def latest_counts_pm(utc: Display = True) -> Result[list[Window]]:
    """Get two overlapping counts since the most recent Tuesday and Friday noon Eastern.
    Select by weekday. Never sum them. Writes the summary and seven weekly UTC CSVs."""
    raw, info = _history(utc)
    data = sanitize.process_last_tue_fri_counts_with_weekly_refresh(raw, use_utc=utc)
    column = _column("window_start", utc)
    rows = read_rows(data, ("weekday", column, "total_count"))
    windows = [
        Window(weekday=r["weekday"], window_start=r[column], total_count=int(r["total_count"]))
        for r in rows
    ]
    return Result[list[Window]](result=windows, **info.model_dump())


@mcp.tool(annotations=WRITES_FILES)
def tweets_by_15min_grouped_pm(
    utc: Display = True, limit: Limit = DEFAULT_LIMIT, cursor: PageCursor = None,
) -> Page[Bucket]:
    """Get 15-minute counts through the current partial interval, zero-filled since the first post.
    The latest 96 rows cover up to 24 hours. Writes eight full and sliced UTC/Eastern CSVs."""
    raw, info = _history(utc, write_15min=False)
    return history_page(
        sanitize.process_by_15min(raw, use_utc=utc), info, key="15min",
        column=_column("15m_bucket_start", utc), limit=limit, cursor=cursor,
    )


@mcp.tool(annotations=WRITES_FILES)
def total_tweet_count_pm() -> Result[int]:
    """Count all stored XTracker posts, including historical backfills. Only a refresh writes files."""
    raw, info = _history(True)
    return Result[int](result=sanitize.count_tweets(raw), **info.model_dump())


@mcp.tool(annotations=WRITES_FILES)
def avg_tweets_per_day_pm(utc: Calendar = True) -> Result[float]:
    """Mean posts per calendar day from the first post through today. Includes empty and partial days.
    Returns zero for empty history. Only a refresh writes files."""
    raw, info = _history(utc)
    return Result[float](result=sanitize.get_average_tweets_per_day(raw, use_utc=utc), **info.model_dump())


@mcp.tool(annotations=WRITES_FILES)
def iso_first_tweet_date_pm(utc: Display = True) -> Result[Timestamp]:
    """Find the earliest stored post timestamp. Empty history returns no_data. Only a refresh writes files."""
    raw, info = _history(utc)
    value = _first_post(raw).astimezone(timezone.utc if utc else sanitize.ET_TZ).isoformat()
    return Result[Timestamp](result=value, **info.model_dump())


@mcp.tool(annotations=CLOCK_ONLY)
def iso_time_now_pm(utc: Display = True) -> Timestamp:
    """Get the current server clock as ISO 8601 with a numeric offset. No fetch or file writes."""
    return pm.get_time_now_pm(use_utc=utc)


@mcp.tool(annotations=WRITES_FILES)
def data_timespan_pm() -> Result[int]:
    """Whole seconds from the earliest stored post to now. Empty history returns no_data.
    Only a refresh writes files."""
    raw, info = _history(True)
    seconds = int((datetime.now(timezone.utc) - _first_post(raw)).total_seconds())
    return Result[int](result=seconds, **info.model_dump())


@mcp.tool(annotations=WRITES_FILES)
def utc_csv_bytes_pm(
    utc: Display = True, limit: Limit = DEFAULT_LIMIT, cursor: PageCursor = None,
) -> Page[Timestamp]:
    """Get individual post times from full history. Returns a JSON array of ISO timestamps
    with milliseconds, preserving duplicate instants. No IDs or text. Only a refresh writes files."""
    raw, info = _history(utc, "full")
    return history_page(
        sanitize.timestamp_export(raw, use_utc=utc), info, key="full",
        column="timestamp", limit=limit, cursor=cursor,
    )


@mcp.tool(annotations=WRITES_FILES)
def cc_csv_bytes_pm(
    utc: Display = True, limit: Limit = DEFAULT_LIMIT, cursor: PageCursor = None,
) -> Page[Timestamp]:
    """Get individual post times for six calendar months selected in Eastern time at cache refresh.
    Returns ISO timestamps with milliseconds, preserving duplicates. Only a refresh writes files."""
    raw, info = _history(utc, "recent")
    return history_page(
        sanitize.timestamp_export(raw, use_utc=utc), info, key="recent",
        column="timestamp", limit=limit, cursor=cursor,
    )


@mcp.tool(annotations=WRITES_FILES)
def fetch_latest_non_reply_posts_tg(
    n: PostCount = tg.DEFAULT_POST_COUNT, utc: Display = True,
    limit: Limit = DEFAULT_LIMIT, cursor: PageCursor = None,
) -> Page[Bucket]:
    """Fallback 15-minute counts from @elonalert. Retains self-replies and excludes replies to
    others after collecting up to n linked X posts. Edge intervals may be partial. Every page
    fetches Telegram and writes raw, UTC and Eastern CSVs. Do not combine with XTracker counts."""
    data = tg.fetch_tg_posts_by_15min(n, utc)
    return history_page(
        data.encode(), _snapshot(tg.TG_RAW_OUTPUT_PATH, utc, "telegram"),
        key=f"15min/{n}", column=_column("15m_bucket_start", utc), limit=limit, cursor=cursor,
    )
