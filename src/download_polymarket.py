"""Download and process tweets from the Polymarket XTracker API endpoint."""
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import requests

from src.db import (
    append_tweets,
    database_to_csv_with_timestamps,
    get_most_recent_timestamp,
)
from src.sanitize import (
    DOWNLOAD_DIR,
    ET_TZ,
    count_tweets,
    create_clean_timestamps_csv,
    get_average_tweets_per_day,
    get_first_tweet_timestamp,
    process_by_15min,
    process_by_date,
    process_by_hour,
    process_by_week,
    process_by_weekday,
    process_last_tue_fri_counts_with_weekly_refresh,
    sanitize_csv_to_file,
    save_tweets_to_csv,
    timestamp_export,
)

from src.storage import data_lock

logger = logging.getLogger(__name__)

# Polymarket API endpoint
POLYMARKET_API_URL = "https://xtracker.polymarket.com/api/users/elonmusk/posts"

# Output directories
DOWNLOAD_DIR_PM = os.path.join(DOWNLOAD_DIR, "polymarket_main")
DOWNLOAD_DIR_PM_RAW = os.path.join(DOWNLOAD_DIR, "polymarket_raw")

os.makedirs(DOWNLOAD_DIR_PM, exist_ok=True)
os.makedirs(DOWNLOAD_DIR_PM_RAW, exist_ok=True)

# Output paths
RAW_PM_PATH = os.path.join(DOWNLOAD_DIR_PM, 'raw_elonmusk_pm.csv')
PRE_PM_PREFIX = os.path.join(DOWNLOAD_DIR_PM, 'pre_elonmusk_pm')
PRE_PM_PATH = f"{PRE_PM_PREFIX}.csv"
CLEAN_PM_PREFIX = os.path.join(DOWNLOAD_DIR_PM, 'clean_elonmusk_pm')
CLEAN_PM_PATH = f"{CLEAN_PM_PREFIX}.csv"
CC_PM_PREFIX = os.path.join(DOWNLOAD_DIR_PM, 'cc_elonmusk_pm')
CC_PM_PATH = f"{CC_PM_PREFIX}.csv"
UTC_PM_PREFIX = os.path.join(DOWNLOAD_DIR_PM, 'utc_elonmusk_pm')
UTC_PM_PATH = f"{UTC_PM_PREFIX}.csv"

ENCODING = 'utf-8'
DEFAULT_LOOKBACK_HOURS = 1


class XTrackerFetchError(RuntimeError):
    """The upstream request failed or XTracker returned an invalid response."""


def _lookback_delta(lookback_hours: int | None) -> timedelta:
    hours = DEFAULT_LOOKBACK_HOURS if lookback_hours is None else lookback_hours
    if isinstance(hours, bool) or not isinstance(hours, int) or hours < 1:
        raise ValueError("lookback must be a positive whole number of hours")
    try:
        return timedelta(hours=hours)
    except OverflowError as exc:
        raise ValueError("lookback is too large") from exc


def _check_modify_date(path: str, modify_date: float = 300) -> bool:
    """Check if file exists and was modified within the specified time window."""
    return (
        os.path.exists(path)
        and time.time() - os.path.getmtime(path) < modify_date
    )


def _save_raw_json_response(response_data: dict, filename_prefix: str = "fetch") -> None:
    """Save raw JSON response to timestamped file for debugging."""
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    # Save pretty JSON
    json_path = os.path.join(DOWNLOAD_DIR_PM_RAW, f"{filename_prefix}_{timestamp}.json")
    try:
        with open(json_path, 'w', encoding=ENCODING) as f:
            json.dump(response_data, f, indent=2)
        logger.info(f"Saved raw JSON response to {json_path}")
    except Exception as e:
        logger.warning(f"Failed to save raw JSON response: {e}")


def _sanitize_text(text: str) -> str:
    """Remove newlines and carriage returns from text."""
    return text.replace('\n', ' ').replace('\r', ' ').strip()


def fetch_tweets_from_api(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> list[dict[str, str]]:
    """Fetch tweets from Polymarket API.

    Args:
        start_date: Optional ISO datetime string (e.g., "2025-11-25T17:00:00.000Z")
        end_date: Optional ISO datetime string (e.g., "2025-12-02T17:00:59.000Z")

    Returns:
        List of dicts with 'id' and 'text' keys
    """
    params = {}
    if start_date:
        params['startDate'] = start_date
    if end_date:
        params['endDate'] = end_date

    try:
        logger.info(f"Fetching from Polymarket API: {POLYMARKET_API_URL}")
        if params:
            logger.info(f"Query parameters: {params}")

        response = requests.get(POLYMARKET_API_URL, params=params, timeout=30)
        response.raise_for_status()

        data = response.json()

        # Save raw response for debugging
        _save_raw_json_response(data, "fetch")

        if not isinstance(data, dict) or data.get('success') is not True:
            raise RuntimeError("XTracker API did not return success=true")

        posts = data.get('data')
        if not isinstance(posts, list):
            raise RuntimeError("XTracker API did not return a posts list")
        logger.info(f"Received {len(posts)} posts from API")

        # Extract id (platformId) and text (content)
        tweets = []
        for post in posts:
            platform_id = post.get('platformId')
            content = post.get('content')

            if platform_id and content:
                tweets.append(
                    {
                        'id': str(platform_id),
                        'text': _sanitize_text(content)
                    },
                )

        logger.info(f"Extracted {len(tweets)} valid tweets")
        return tweets

    except Exception as e:
        logger.error(f"Error fetching from Polymarket API: {e}")
        raise XTrackerFetchError("Failed to fetch posts from XTracker") from e


@data_lock()
def fetch_and_update_database(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    auto_detect_start: bool = True,
    lookback_hours: int | None = None,
) -> tuple[int, int]:
    """Fetch new tweets from API and update the database.

    Args:
        start_date: Optional start date (ISO format)
        end_date: Optional end date (ISO format)
        auto_detect_start: If True and no start_date provided, auto-detect from database
        lookback_hours: Hours before the newest stored post (default one hour).
            An explicit lookback uses current UTC time when the database is empty
            and cannot be combined with start_date or auto_detect_start=False.

    Returns:
        Tuple of (total_tweets_in_db, new_tweets_added)
    """
    lookback = _lookback_delta(lookback_hours)
    if lookback_hours is not None and (start_date is not None or not auto_detect_start):
        raise ValueError("lookback requires automatic start-date detection")

    if auto_detect_start and start_date is None:
        most_recent = get_most_recent_timestamp()
        if most_recent is None and lookback_hours is not None:
            most_recent = datetime.now(timezone.utc)
        if most_recent is not None:
            try:
                buffered_start = most_recent - lookback
            except OverflowError as exc:
                raise ValueError("lookback extends before the supported date range") from exc
            start_date = buffered_start.strftime("%Y-%m-%dT%H:%M:%S.000Z")
            logger.info(
                "Fetching posts from %s with a %s-hour lookback",
                start_date,
                int(lookback.total_seconds() // 3600),
            )
        else:
            logger.info("Database empty, fetching without a start date")

    # Fetch from API
    tweets = fetch_tweets_from_api(start_date, end_date)

    # Append to database with deduplication
    total, added = append_tweets(tweets)

    return total, added


@data_lock()
def _download_all_pm(
    force: bool = False,
    lookback_hours: int | None = None,
    *,
    write_15min: bool = True,
) -> tuple[bytes, bytes, bytes]:
    """Download and process Polymarket tweets with 5-minute caching.

    Set force=True to bypass the cache freshness check and fetch new data.
    An explicit lookback_hours also bypasses the cache and widens the fetch.

    Returns:
        tuple of (clean_csv_bytes, utc_csv_bytes, cc_csv_bytes)
    """
    # Check cache freshness (5 minutes)
    if not force and lookback_hours is None and all(
        _check_modify_date(p)
        for p in (RAW_PM_PATH, PRE_PM_PATH, CLEAN_PM_PATH, UTC_PM_PATH, CC_PM_PATH)
    ):
        logger.info('Using cached Polymarket files')
        with open(CLEAN_PM_PATH, 'rb') as f:
            clean_bytes = f.read()
        with open(UTC_PM_PATH, 'rb') as f:
            utc_bytes = f.read()
        with open(CC_PM_PATH, 'rb') as f:
            cc_bytes = f.read()
        return clean_bytes, utc_bytes, cc_bytes
    else:
        logger.info('Fetching fresh Polymarket data')

        # Fetch and update database
        total, added = fetch_and_update_database(
            auto_detect_start=True,
            lookback_hours=lookback_hours,
        )
        logger.info(f"Database updated: {total} total tweets, {added} new tweets added")

        # Convert database to 3-column CSV format
        raw_csv_bytes = database_to_csv_with_timestamps()
        save_tweets_to_csv(raw_csv_bytes, RAW_PM_PATH)

        # Sanitize
        pre_bytes = sanitize_csv_to_file(raw_csv_bytes, PRE_PM_PREFIX)

        # Create clean timestamps
        clean_bytes, utc_bytes, cc_bytes = create_clean_timestamps_csv(
            pre_bytes,
            CLEAN_PM_PREFIX,
            UTC_PM_PREFIX,
            CC_PM_PREFIX,
            write_15min=write_15min,
        )

        return clean_bytes, utc_bytes, cc_bytes


def _download_pm(force: bool = False, lookback_hours: int | None = None) -> bytes:
    """Download and process Polymarket tweets, return clean CSV bytes."""
    clean_bytes, _, _ = _download_all_pm(force, lookback_hours)
    return clean_bytes


# Mirror all the endpoint functions from download.py

@data_lock()
def get_tweets_by_hour_pm(
    force: bool = False, lookback_hours: int | None = None, *, use_utc: bool = True,
) -> str:
    """Return normalized tweet counts grouped by hour in UTC or Eastern time as CSV text."""
    return process_by_hour(_download_pm(force, lookback_hours), use_utc=use_utc).decode(ENCODING)


@data_lock()
def get_tweets_by_date_pm(
    force: bool = False, lookback_hours: int | None = None, *, use_utc: bool = True,
) -> str:
    """Return tweet counts grouped by date in UTC or Eastern time as CSV text."""
    return process_by_date(_download_pm(force, lookback_hours), use_utc=use_utc).decode(ENCODING)


@data_lock()
def get_tweets_by_weekday_pm(
    force: bool = False, lookback_hours: int | None = None, *, use_utc: bool = True,
) -> str:
    """Return tweet counts grouped by weekday in UTC or Eastern time as CSV text."""
    return process_by_weekday(_download_pm(force, lookback_hours), use_utc=use_utc).decode(ENCODING)


def _anchor_from_param(anchor: int) -> int:
    if anchor not in range(7):
        raise ValueError("anchor must be in range 0..6 (0=Mon .. 6=Sun).")
    return anchor


@data_lock()
def get_tweets_by_week_pm(
    anchor: int = 4,
    use_utc: bool = True,
    force: bool = False,
    lookback_hours: int | None = None,
) -> str:
    """Return tweet counts grouped by week (starts on Friday 12:00 ET) as CSV text."""
    anchor = _anchor_from_param(anchor)
    return process_by_week(
        _download_pm(force, lookback_hours),
        anchor_weekday=anchor,
        use_utc=use_utc,
    ).decode(ENCODING)


@data_lock()
def get_latest_counts_pm(
    force: bool = False, lookback_hours: int | None = None, *, use_utc: bool = True,
) -> str:
    """Return Tue/Fri counts as CSV text while refreshing weekly UTC CSVs for Polymarket data."""
    return process_last_tue_fri_counts_with_weekly_refresh(
        _download_pm(force, lookback_hours), use_utc=use_utc,
    ).decode(ENCODING)


@data_lock()
def get_tweets_by_15min_pm(
    force: bool = False, lookback_hours: int | None = None, *, use_utc: bool = True,
) -> str:
    """Return tweet counts grouped into 15-minute buckets in UTC or Eastern time as CSV text."""
    # Generate the response and all eight exports together, even on a cache hit.
    clean_bytes, _, _ = _download_all_pm(force, lookback_hours, write_15min=False)
    return process_by_15min(clean_bytes, use_utc=use_utc).decode(ENCODING)


@data_lock()
def get_total_tweets_pm(force: bool = False, lookback_hours: int | None = None) -> int:
    """Return the total number of tweets from Polymarket data."""
    return count_tweets(_download_pm(force, lookback_hours))


@data_lock()
def get_avg_per_day_pm(
    force: bool = False, lookback_hours: int | None = None, *, use_utc: bool = True,
) -> float:
    """Return average posts per calendar day in the selected timezone."""
    return get_average_tweets_per_day(_download_pm(force, lookback_hours), use_utc=use_utc)


@data_lock()
def get_first_tweet_date_pm(
    force: bool = False, lookback_hours: int | None = None, *, use_utc: bool = True,
) -> str:
    """Return the earliest post time with a numeric timezone offset."""
    dt = get_first_tweet_timestamp(_download_pm(force, lookback_hours))
    return dt.astimezone(timezone.utc if use_utc else ET_TZ).isoformat()


def get_time_now_pm(*, use_utc: bool = True) -> str:
    """Return the current time with a numeric timezone offset."""
    return datetime.now(timezone.utc if use_utc else ET_TZ).isoformat()


@data_lock()
def get_data_range_pm(force: bool = False, lookback_hours: int | None = None) -> int:
    """Return the elapsed seconds between the first tweet and now (ET)."""
    first_tweet = get_first_tweet_timestamp(
        _download_pm(force, lookback_hours),
    ).astimezone(ET_TZ)
    now_et = datetime.now(ET_TZ)
    return int((now_et - first_tweet).total_seconds())


@data_lock()
def get_utc_csv_pm(
    force: bool = False, lookback_hours: int | None = None, *, use_utc: bool = True,
) -> str:
    """Return the full timestamp history in UTC or Eastern time."""
    _, utc_bytes, _ = _download_all_pm(force, lookback_hours)
    return timestamp_export(utc_bytes, use_utc=use_utc).decode(ENCODING)


@data_lock()
def get_cc_csv_pm(
    force: bool = False, lookback_hours: int | None = None, *, use_utc: bool = True,
) -> str:
    """Keep the cached six-month selection when changing display timezone."""
    _, _, cc_bytes = _download_all_pm(force, lookback_hours)
    return timestamp_export(cc_bytes, use_utc=use_utc).decode(ENCODING)
