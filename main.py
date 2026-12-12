import logging
import re
from typing import Any, Callable

from starlette.requests import Request
from starlette.responses import Response, StreamingResponse

from src.download_polymarket import (
    get_avg_per_day_pm, get_cc_csv_pm, get_data_range_pm, get_first_tweet_date_pm, get_latest_counts_pm,
    get_time_now_pm,
    get_total_tweets_pm, get_tweets_by_15min_pm, get_tweets_by_date_pm, get_tweets_by_hour_pm, get_tweets_by_week_pm,
    get_tweets_by_weekday_pm, get_utc_csv_pm,
)
from src.download_tg import DEFAULT_POST_COUNT, fetch_tg_posts_by_15min
from src.mcp_tools import mcp


# ---------- HTTP app and routes ----------
app = mcp.streamable_http_app()  # MCP transport at /mcp


def _make_stream_handler(
    func: Callable[..., Any], *, with_utc: bool = False,
) -> Callable[[Request], StreamingResponse]:
    """
    Wrap a callable without data refresh parameters into a Starlette route handler returning StreamingResponse.
    Ensures consistent media type and basic error handling without changing payload format.
    """

    def handler(request: Request) -> StreamingResponse:
        try:
            result = func(use_utc=_parse_utc(request)) if with_utc else func()
            body = result if isinstance(result, (str, bytes)) else str(result)
            return StreamingResponse((body,), media_type="text/plain")
        except ValueError as exc:
            return StreamingResponse((f"invalid query: {exc}",), status_code=400, media_type="text/plain")
        except Exception as exc:
            logging.getLogger(__name__).exception(
                "Unhandled error in handler for %s", getattr(func, "__name__", str(func)),
            )
            return StreamingResponse((f"error: {exc}",), status_code=500, media_type="text/plain")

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


def _parse_utc(request: Request) -> bool:
    return _parse_bool_flag(request, "utc", default=True)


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


def _parse_lookback(request: Request) -> int | None:
    raw = request.query_params.get("lookback")
    if raw is None:
        return None
    if re.fullmatch(r"[1-9][0-9]*h", raw) is None:
        raise ValueError("lookback must be a positive whole number of hours, e.g. 9999h")
    return int(raw[:-1])


def _make_force_stream_handler(
    func: Callable[..., Any], *, with_utc: bool = False, media_type: str = "text/csv",
) -> Callable[[Request], StreamingResponse]:
    def handler(request: Request) -> StreamingResponse:
        try:
            force = _parse_bool_flag(request, "force")
            lookback_hours = _parse_lookback(request)
            options = {}
            if with_utc:
                options["use_utc"] = _parse_utc(request)
            if lookback_hours is not None:
                options["lookback_hours"] = lookback_hours
            result = func(force, **options)
            body = result if isinstance(result, (str, bytes)) else str(result)
            return StreamingResponse((body,), media_type=media_type)
        except ValueError as exc:
            return StreamingResponse((f"invalid query: {exc}",), status_code=400, media_type="text/plain")
        except Exception as exc:
            logging.getLogger(__name__).exception(
                "Unhandled error in handler for %s", getattr(func, "__name__", str(func)),
            )
            return StreamingResponse((f"error: {exc}",), status_code=500, media_type="text/plain")

    return handler


def _week_handler_factory(
    func: Callable[..., str],
) -> Callable[[Request], StreamingResponse]:
    def handler(request: Request) -> StreamingResponse:
        try:
            anchor = _parse_anchor(request)
            utc_flag = _parse_utc(request)
            force = _parse_bool_flag(request, "force")
            lookback_hours = _parse_lookback(request)
            if lookback_hours is None:
                result = func(anchor, utc_flag, force)
            else:
                result = func(anchor, utc_flag, force, lookback_hours=lookback_hours)
            body = result if isinstance(result, (str, bytes)) else str(result)
            return StreamingResponse((body,), media_type="text/csv")
        except ValueError as exc:
            return StreamingResponse((f"invalid query: {exc}",), status_code=400, media_type="text/plain")
        except Exception as exc:
            logging.getLogger(__name__).exception(
                "Unhandled error in week handler for %s", getattr(func, "__name__", str(func)),
            )
            return StreamingResponse((f"error: {exc}",), status_code=500, media_type="text/plain")

    return handler


def _tg_fetch_handler(request: Request) -> Response:
    try:
        count = _parse_post_count(request)
        utc_flag = _parse_utc(request)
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

# Polymarket endpoint handlers
hour_pm = _make_force_stream_handler(get_tweets_by_hour_pm, with_utc=True)
date_pm = _make_force_stream_handler(get_tweets_by_date_pm, with_utc=True)
weekday_pm = _make_force_stream_handler(get_tweets_by_weekday_pm, with_utc=True)
week_pm = _week_handler_factory(get_tweets_by_week_pm)
latest_pm = _make_force_stream_handler(get_latest_counts_pm, with_utc=True)
fifteen_pm = _make_force_stream_handler(get_tweets_by_15min_pm, with_utc=True)
total_pm = _make_force_stream_handler(get_total_tweets_pm, media_type="text/plain")
avg_day_pm = _make_force_stream_handler(get_avg_per_day_pm, with_utc=True, media_type="text/plain")
iso_first_tweet_pm = _make_force_stream_handler(get_first_tweet_date_pm, with_utc=True, media_type="text/plain")
now_pm = _make_stream_handler(get_time_now_pm, with_utc=True)
data_span_pm = _make_force_stream_handler(get_data_range_pm, media_type="text/plain")
utc_csv_pm = _make_force_stream_handler(get_utc_csv_pm, with_utc=True)
cc_csv_pm = _make_force_stream_handler(get_cc_csv_pm, with_utc=True)

# Starlette route registration
app.add_route("/", bump, methods=["GET", "POST"])  # healthcheck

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
app.add_route("/pm/utc_csv", utc_csv_pm, methods=["GET"])  # full timestamp CSV
app.add_route("/pm/cc_csv", cc_csv_pm, methods=["GET"])  # recent six-month timestamp CSV

# Telegram fallback route
app.add_route("/tg/fetch", _tg_fetch_handler, methods=["GET"])


if __name__ == "__main__":
    mcp.run(transport="stdio")
