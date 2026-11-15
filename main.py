import logging
import re
from typing import Any, Callable

from mcp.server.fastmcp import FastMCP
from starlette.requests import Request
from starlette.responses import Response, StreamingResponse

from src.download import (
    get_avg_per_day, get_cc_csv, get_data_range, get_first_tweet_date, get_time_now, get_total_tweets,
    get_tweets_by_15min, get_tweets_by_date, get_tweets_by_hour, get_tweets_by_week, get_tweets_by_weekday, get_utc_csv,
)
from src.download_polymarket import (
    get_avg_per_day_pm, get_cc_csv_pm, get_data_range_pm, get_first_tweet_date_pm, get_latest_counts_pm, get_time_now_pm,
    get_total_tweets_pm, get_tweets_by_15min_pm, get_tweets_by_date_pm, get_tweets_by_hour_pm, get_tweets_by_week_pm,
    get_tweets_by_weekday_pm, get_utc_csv_pm,
)
from src.download_tg import DEFAULT_POST_COUNT, fetch_tg_posts_by_15min

mcp = FastMCP(
    name="xtracker-mcp",
    instructions=(
        "This MCP server exposes tools that fetch and aggregate public tweet data "
        "for handle `elonmusk` on platform `X` via the XTracker API."
    ),
)


# ---------- MCP tools ----------
@mcp.tool()
def tweets_by_hour_grouped() -> str:
    """Return normalized tweet counts grouped by hour (ET) as CSV text."""
    return get_tweets_by_hour()


@mcp.tool()
def tweets_by_date_grouped() -> str:
    """Return tweet counts grouped by date (ET) as CSV text."""
    return get_tweets_by_date()


@mcp.tool()
def tweets_by_weekday_grouped() -> str:
    """Return tweet counts grouped by weekday (ET) as CSV text."""
    return get_tweets_by_weekday()


@mcp.tool()
def tweets_by_week_grouped(anchor: int = 4, utc: bool = False) -> str:
    """Return tweet counts grouped by week (anchor weekday 0=Mon .. 6=Sun, default Friday noon ET) as CSV text."""
    return get_tweets_by_week(anchor, utc)


@mcp.tool()
def tweets_by_15min_grouped() -> str:
    """Return tweet counts grouped into 15-minute buckets (ET) aligned to wall-clock quarter-hour boundaries as CSV text."""
    return get_tweets_by_15min()


# @mcp.tool()
# def tweets_by_15min_recent_grouped(months: int = 6) -> str:
#     """Return tweet counts grouped into 15-minute buckets (ET), trimmed to last N months (default 6), as CSV text."""
#     return get_tweets_by_15min_recent(months)


@mcp.tool()
def total_tweet_count() -> int:
    """Return the total number of tweets."""
    return get_total_tweets()


@mcp.tool()
def avg_tweets_per_day() -> float:
    """Return the average tweets per day."""
    return get_avg_per_day()


@mcp.tool()
def iso_first_tweet_date() -> str:
    """Return the ISO timestamp of the first tweet (ET)."""
    return get_first_tweet_date()


@mcp.tool()
def iso_time_now() -> str:
    """Return the current ET ISO timestamp."""
    return get_time_now()


@mcp.tool()
def data_timespan() -> int:
    """Return the elapsed seconds between the first tweet and now (ET)."""
    return get_data_range()


@mcp.tool()
def utc_csv_bytes() -> str:
    """Return the utc_elonmusk.csv file as raw bytes."""
    return get_utc_csv()


@mcp.tool()
def cc_csv_bytes() -> str:
    """Return the cc_elonmusk.csv file (recent 6 months) as raw bytes."""
    return get_cc_csv()


# ---------- Polymarket MCP tools ----------
@mcp.tool()
def tweets_by_hour_grouped_pm() -> str:
    """Return normalized tweet counts grouped by hour (ET) from Polymarket data as CSV text."""
    return get_tweets_by_hour_pm()


@mcp.tool()
def tweets_by_date_grouped_pm() -> str:
    """Return tweet counts grouped by date (ET) from Polymarket data as CSV text."""
    return get_tweets_by_date_pm()


@mcp.tool()
def tweets_by_weekday_grouped_pm() -> str:
    """Return tweet counts grouped by weekday (ET) from Polymarket data as CSV text."""
    return get_tweets_by_weekday_pm()


@mcp.tool()
def tweets_by_week_grouped_pm(anchor: int = 4, utc: bool = False) -> str:
    """Return tweet counts grouped by week (anchor weekday 0=Mon .. 6=Sun, default Friday noon ET) from Polymarket data as CSV text."""
    return get_tweets_by_week_pm(anchor, utc)


@mcp.tool()
def latest_counts_pm() -> str:
    """Return Tue/Fri counts and refresh weekly UTC CSVs from Polymarket data as CSV text."""
    return get_latest_counts_pm()


@mcp.tool()
def tweets_by_15min_grouped_pm() -> str:
    """Return tweet counts grouped into 15-minute buckets (ET) from Polymarket data as CSV text."""
    return get_tweets_by_15min_pm()


@mcp.tool()
def total_tweet_count_pm() -> int:
    """Return the total number of tweets from Polymarket data."""
    return get_total_tweets_pm()


@mcp.tool()
def avg_tweets_per_day_pm() -> float:
    """Return the average tweets per day from Polymarket data."""
    return get_avg_per_day_pm()


@mcp.tool()
def iso_first_tweet_date_pm() -> str:
    """Return the ISO timestamp of the first tweet (ET) from Polymarket data."""
    return get_first_tweet_date_pm()


@mcp.tool()
def iso_time_now_pm() -> str:
    """Return the current ET ISO timestamp (Polymarket endpoint)."""
    return get_time_now_pm()


@mcp.tool()
def data_timespan_pm() -> int:
    """Return the elapsed seconds between the first tweet and now (ET) from Polymarket data."""
    return get_data_range_pm()


@mcp.tool()
def utc_csv_bytes_pm() -> str:
    """Return the utc_elonmusk_pm.csv file from Polymarket data as raw bytes."""
    return get_utc_csv_pm()


@mcp.tool()
def cc_csv_bytes_pm() -> str:
    """Return the cc_elonmusk_pm.csv file (recent 6 months) from Polymarket data as raw bytes."""
    return get_cc_csv_pm()


# ---------- Telegram fallback MCP tools ----------
@mcp.tool()
def fetch_latest_non_reply_posts_tg(
    n: int = DEFAULT_POST_COUNT,
    utc: bool = False,
) -> str:
    """Fetch n total @elonalert posts, filter replies, and return 15-minute CSV."""
    return fetch_tg_posts_by_15min(n, utc)


# ---------- HTTP app and routes ----------
app = mcp.streamable_http_app()  # MCP routes live at /mcp/


def _make_stream_handler(func: Callable[[], Any]) -> Callable[[Request], StreamingResponse]:
    """
    Wrap a zero-arg callable into a Starlette route handler returning StreamingResponse.
    Ensures consistent media type and basic error handling without changing payload format.
    """

    def handler(request: Request) -> StreamingResponse:
        try:
            result = func()
            body = result if isinstance(result, (str, bytes)) else str(result)
            return StreamingResponse(body, media_type="text/event-stream")
        except Exception as exc:
            logging.getLogger(__name__).exception(
                "Unhandled error in handler for %s", getattr(func, "__name__", str(func)),
            )
            return StreamingResponse(f"error: {exc}", status_code=500, media_type="text/event-stream")

    return handler


def _parse_anchor(request: Request) -> int:
    raw = request.query_params.get("a")
    if raw is None:
        return 4
    try:
        anchor = int(raw)
    except ValueError:
        raise ValueError("query parameter 'a' must be an integer between 0 and 6")
    if anchor not in range(7):
        raise ValueError("query parameter 'a' must be between 0 and 6")
    return anchor


def _parse_bool_flag(request: Request, param: str, default: bool = False) -> bool:
    raw = request.query_params.get(param)
    if raw is None:
        return default
    val = raw.lower()
    if val in {"1", "true", "yes", "on"}:
        return True
    if val in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"query parameter '{param}' must be a boolean (true/false)")


def _parse_post_count(request: Request) -> int:
    raw = request.query_params.get("n")
    if raw is None:
        return DEFAULT_POST_COUNT
    try:
        count = int(raw)
    except ValueError:
        raise ValueError("query parameter 'n' must be an integer")
    if count < 1:
        raise ValueError("query parameter 'n' must be at least 1")
    return count


def _parse_lookback(request: Request, allow_lookback: bool) -> int | None:
    raw = request.query_params.get("lookback")
    if raw is None:
        return None
    if not allow_lookback:
        raise ValueError("lookback is supported only on /pm data endpoints")
    if re.fullmatch(r"[1-9][0-9]*h", raw) is None:
        raise ValueError("lookback must be a positive whole number of hours, e.g. 9999h")
    return int(raw[:-1])


def _make_force_stream_handler(
    func: Callable[..., Any],
    *,
    allow_lookback: bool = False,
) -> Callable[[Request], StreamingResponse]:
    def handler(request: Request) -> StreamingResponse:
        try:
            force = _parse_bool_flag(request, "force")
            lookback_hours = _parse_lookback(request, allow_lookback)
            if lookback_hours is None:
                result = func(force)
            else:
                result = func(force, lookback_hours=lookback_hours)
            body = result if isinstance(result, (str, bytes)) else str(result)
            return StreamingResponse(body, media_type="text/event-stream")
        except ValueError as exc:
            return StreamingResponse(f"invalid query: {exc}", status_code=400, media_type="text/event-stream")
        except Exception as exc:
            logging.getLogger(__name__).exception(
                "Unhandled error in handler for %s", getattr(func, "__name__", str(func)),
            )
            return StreamingResponse(f"error: {exc}", status_code=500, media_type="text/event-stream")

    return handler


def _week_handler_factory(
    func: Callable[..., str],
    *,
    allow_lookback: bool = False,
) -> Callable[[Request], StreamingResponse]:
    def handler(request: Request) -> StreamingResponse:
        try:
            anchor = _parse_anchor(request)
            utc_flag = _parse_bool_flag(request, "utc")
            force = _parse_bool_flag(request, "force")
            lookback_hours = _parse_lookback(request, allow_lookback)
            if lookback_hours is None:
                result = func(anchor, utc_flag, force)
            else:
                result = func(anchor, utc_flag, force, lookback_hours=lookback_hours)
            body = result if isinstance(result, (str, bytes)) else str(result)
            return StreamingResponse(body, media_type="text/event-stream")
        except ValueError as exc:
            return StreamingResponse(f"invalid query: {exc}", status_code=400, media_type="text/event-stream")
        except Exception as exc:
            logging.getLogger(__name__).exception(
                "Unhandled error in week handler for %s", getattr(func, "__name__", str(func)),
            )
            return StreamingResponse(f"error: {exc}", status_code=500, media_type="text/event-stream")

    return handler


def _tg_fetch_handler(request: Request) -> Response:
    try:
        count = _parse_post_count(request)
        utc_flag = _parse_bool_flag(request, "utc")
        return Response(
            fetch_tg_posts_by_15min(count, utc_flag),
            media_type="text/csv",
        )
    except ValueError as exc:
        return Response(
            f"invalid query: {exc}",
            status_code=400,
            media_type="text/plain",
        )
    except Exception as exc:
        logging.getLogger(__name__).exception("Unhandled error in TG fetch handler")
        return Response(
            f"error: {exc}",
            status_code=500,
            media_type="text/plain",
        )


bump = _make_stream_handler(lambda: "ok!")
hour = _make_force_stream_handler(get_tweets_by_hour)
date = _make_force_stream_handler(get_tweets_by_date)
weekday = _make_force_stream_handler(get_tweets_by_weekday)
week = _week_handler_factory(get_tweets_by_week)
fifteen = _make_force_stream_handler(get_tweets_by_15min)
# fifteen_with_empty = _make_force_stream_handler(get_tweets_by_15min_with_empty)
# fifteen_recent = _make_force_stream_handler(lambda force: get_tweets_by_15min_recent(6))

# Other info endpoints
total = _make_force_stream_handler(get_total_tweets)
avg_day = _make_force_stream_handler(get_avg_per_day)
iso_first_tweet = _make_force_stream_handler(get_first_tweet_date)
now = _make_stream_handler(get_time_now)
data_span = _make_force_stream_handler(get_data_range)
utc_csv = _make_force_stream_handler(get_utc_csv)
cc_csv = _make_force_stream_handler(get_cc_csv)

# Polymarket endpoint handlers
hour_pm = _make_force_stream_handler(get_tweets_by_hour_pm, allow_lookback=True)
date_pm = _make_force_stream_handler(get_tweets_by_date_pm, allow_lookback=True)
weekday_pm = _make_force_stream_handler(get_tweets_by_weekday_pm, allow_lookback=True)
week_pm = _week_handler_factory(get_tweets_by_week_pm, allow_lookback=True)
latest_pm = _make_force_stream_handler(get_latest_counts_pm, allow_lookback=True)
fifteen_pm = _make_force_stream_handler(get_tweets_by_15min_pm, allow_lookback=True)
total_pm = _make_force_stream_handler(get_total_tweets_pm, allow_lookback=True)
avg_day_pm = _make_force_stream_handler(get_avg_per_day_pm, allow_lookback=True)
iso_first_tweet_pm = _make_force_stream_handler(get_first_tweet_date_pm, allow_lookback=True)
now_pm = _make_stream_handler(get_time_now_pm)
data_span_pm = _make_force_stream_handler(get_data_range_pm, allow_lookback=True)
utc_csv_pm = _make_force_stream_handler(get_utc_csv_pm, allow_lookback=True)
cc_csv_pm = _make_force_stream_handler(get_cc_csv_pm, allow_lookback=True)

# Starlette route registration
app.add_route("/", bump, methods=["GET", "POST"])  # healthcheck
app.add_route("/hour", hour, methods=["GET"])  # CSV
app.add_route("/date", date, methods=["GET"])  # CSV
app.add_route("/weekday", weekday, methods=["GET"])  # CSV
app.add_route("/week", week, methods=["GET"])  # CSV
app.add_route("/15min", fifteen, methods=["GET"])  # CSV aligned to wall-clock 15-minute buckets
# app.add_route("/15min_with_empty", fifteen_with_empty, methods=["GET"])  # CSV including empty intervals
app.add_route("/total", total, methods=["GET"])  # integer as text
app.add_route("/avg_per_day", avg_day, methods=["GET"])  # float as text
app.add_route("/first_tweet_date", iso_first_tweet, methods=["GET"])  # ISO string
app.add_route("/time_now", now, methods=["GET"])  # ISO string
app.add_route("/data_span", data_span, methods=["GET"])  # int seconds as text
app.add_route("/utc_csv", utc_csv, methods=["GET"])  # CSV bytes (UTC timestamps)
app.add_route("/cc_csv", cc_csv, methods=["GET"])  # CSV bytes (recent 6 months ET)

# Polymarket routes
app.add_route("/pm/hour", hour_pm, methods=["GET"])  # CSV
app.add_route("/pm/date", date_pm, methods=["GET"])  # CSV
app.add_route("/pm/weekday", weekday_pm, methods=["GET"])  # CSV
app.add_route("/pm/week", week_pm, methods=["GET"])  # CSV
app.add_route("/pm/latest", latest_pm, methods=["GET"])  # CSV counts since last Tue/Fri noon ET; refreshes weekly CSVs
app.add_route("/pm/15min", fifteen_pm, methods=["GET"])  # CSV
app.add_route("/pm/total", total_pm, methods=["GET"])  # integer as text
app.add_route("/pm/avg_per_day", avg_day_pm, methods=["GET"])  # float as text
app.add_route("/pm/first_tweet_date", iso_first_tweet_pm, methods=["GET"])  # ISO string
app.add_route("/pm/time_now", now_pm, methods=["GET"])  # ISO string
app.add_route("/pm/data_span", data_span_pm, methods=["GET"])  # int seconds as text
app.add_route("/pm/utc_csv", utc_csv_pm, methods=["GET"])  # CSV bytes (UTC timestamps)
app.add_route("/pm/cc_csv", cc_csv_pm, methods=["GET"])  # CSV bytes (recent 6 months ET)

# Telegram fallback route
app.add_route("/tg/fetch", _tg_fetch_handler, methods=["GET"])
