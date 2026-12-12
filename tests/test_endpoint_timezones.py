"""Timezone contracts across the autumn clock change and UTC midnight."""

import asyncio
import csv
import json
from datetime import datetime, timezone

import jsonschema
import pandas as pd
import pytest
from starlette.testclient import TestClient

import main
from src import download_polymarket as pm, download_tg, mcp_tools, sanitize


ROUTES = {
    "/pm/avg_per_day": "avg_tweets_per_day_pm",
    "/pm/hour": "tweets_by_hour_grouped_pm",
    "/pm/weekday": "tweets_by_weekday_grouped_pm",
    "/pm/date": "tweets_by_date_grouped_pm",
    "/pm/week": "tweets_by_week_grouped_pm",
    "/pm/latest": "latest_counts_pm",
    "/pm/15min": "tweets_by_15min_grouped_pm",
    "/pm/first_tweet_date": "iso_first_tweet_date_pm",
    "/pm/time_now": "iso_time_now_pm",
    "/pm/utc_csv": "utc_csv_bytes_pm",
    "/pm/cc_csv": "cc_csv_bytes_pm",
    "/tg/fetch": "fetch_latest_non_reply_posts_tg",
}


@pytest.fixture
def client(monkeypatch, tmp_path):
    now = pd.Timestamp("2026-11-02T02:10:00+00:00")

    class FrozenTimestamp(pd.Timestamp):
        @classmethod
        def now(cls, tz=None):
            return now.tz_convert(tz)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.to_pydatetime().astimezone(tz)

    times = [
        datetime(2026, 10, 30, 16, tzinfo=timezone.utc),  # Friday noon ET
        datetime(2026, 11, 1, 5, 30, tzinfo=timezone.utc),
        datetime(2026, 11, 1, 6, 30, tzinfo=timezone.utc),  # Second 01:30 ET
        datetime(2026, 11, 2, 1, 5, tzinfo=timezone.utc),  # Still Sunday ET
    ]

    def export(zone, posts):
        rows = [dt.astimezone(zone).isoformat(timespec="milliseconds") for dt in posts]
        return ("timestamp\n" + "\n".join(rows) + "\n").encode()

    # Simulate cache files created before exports were sorted.
    cached = (
        export(sanitize.ET_TZ, reversed(times)),
        export(timezone.utc, reversed(times)),
        export(sanitize.ET_TZ, reversed(times[1:])),
    )
    monkeypatch.setattr(pm, "_download_all_pm", lambda *args, **kwargs: cached)
    monkeypatch.setattr(pm, "datetime", Clock)
    monkeypatch.setattr(mcp_tools, "datetime", Clock)
    monkeypatch.setattr(sanitize.pd, "Timestamp", FrozenTimestamp)
    for name in ("DOWNLOAD_OUTPUT_DIR", "DOWNLOAD_DIR_15_ET", "DOWNLOAD_DIR_15_UTC"):
        monkeypatch.setattr(sanitize, name, str(tmp_path / name))
    monkeypatch.setattr(download_tg, "fetch_latest_non_reply_posts", lambda n: list(enumerate(times)))
    monkeypatch.setattr(download_tg, "TG_OUTPUT_PREFIX", str(tmp_path / "tg"))
    monkeypatch.setattr(download_tg, "TG_OUTPUT_PREFIX_UTC", str(tmp_path / "tg_utc"))
    return TestClient(main.app)


def _mcp_data(tool, **arguments):
    text, payload = asyncio.run(main.mcp.call_tool(tool, arguments))
    definition = next(t for t in asyncio.run(main.mcp.list_tools()) if t.name == tool)
    jsonschema.validate(payload, definition.outputSchema)
    if tool != "iso_time_now_pm":
        assert json.loads(text[0].text) == payload
    else:
        assert text[0].text == payload["result"]
    return payload


def _check_mcp_table(path, tool, expected, utc):
    arguments = {} if utc else {"utc": False}
    page = _mcp_data(tool, **arguments)
    assert page["timezone"] == ("UTC" if utc else "America/New_York")
    assert page["source"] == ("telegram" if path == "/tg/fetch" else "xtracker")
    rows = page["result"]
    while page.get("next_cursor"):
        page = _mcp_data(tool, cursor=page["next_cursor"], **arguments)
        rows = page["result"] + rows

    csv_rows = list(csv.DictReader(expected.splitlines()))
    assert len(rows) == len(csv_rows)
    if "total_rows" in page:
        assert len(rows) == page["total_rows"]
    for row, item in zip(rows, csv_rows, strict=True):
        if path in ("/pm/cc_csv", "/pm/utc_csv"):
            assert row == item["timestamp"]
            continue
        converted = {}
        for key, value in item.items():
            if key.endswith(("_utc", "_et")):
                key = "window_start" if path == "/pm/latest" else "bucket_start"
            if key in ("hour", "total_count"):
                value = int(value)
            if key in ("avg", "normalized"):
                value = float(value)
            converted[key] = value
        assert row == converted


@pytest.mark.parametrize(("path", "tool"), ROUTES.items())
def test_timezone_switch_and_mcp_parity(client, path, tool):
    default = client.get(path)
    utc = client.get(path, params={"utc": "true"})
    et = client.get(path, params={"utc": "false"})
    assert default.status_code == utc.status_code == et.status_code == 200
    assert default.text == utc.text != et.text
    assert client.get(path, params={"utc": "bad"}).status_code == 400
    if path == "/pm/avg_per_day":
        assert float(utc.text) == _mcp_data(tool)["result"] == 4 / 4
        assert float(et.text) == _mcp_data(tool, utc=False)["result"] == 4 / 3
        for flag, response in [(True, utc), (False, et)]:
            hours = client.get("/pm/hour", params={"utc": flag})
            dates = client.get("/pm/date", params={"utc": flag})
            hourly_avg = sum(float(r["avg"]) for r in csv.DictReader(hours.text.splitlines()))
            assert float(response.text) == pytest.approx(hourly_avg)
            assert float(response.text) == 4 / len(list(csv.DictReader(dates.text.splitlines())))
        return
    if path in ("/pm/first_tweet_date", "/pm/time_now"):
        assert _mcp_data(tool)["result"] == utc.text
        assert _mcp_data(tool, utc=False)["result"] == et.text
    else:
        _check_mcp_table(path, tool, utc.text, True)
        _check_mcp_table(path, tool, et.text, False)

    if path == "/pm/hour":
        assert list(csv.reader(utc.text.splitlines()))[2][:2] == ["1", "1"]
        assert list(csv.reader(et.text.splitlines()))[2][:2] == ["1", "2"]
    elif path == "/pm/weekday":
        assert utc.text.splitlines()[1].startswith("Monday,1,1.0,")
        assert et.text.splitlines()[1].startswith("Monday,0,0.0,")
    else:
        assert "+00:00" in utc.text and "Z" not in utc.text
        assert "-04:00" in et.text or "-05:00" in et.text
        if path == "/pm/date":
            assert utc.text.startswith("date_start_utc,total_count")
            assert utc.text.splitlines()[-1] == "2026-11-02T00:00:00+00:00,1"
            assert et.text.splitlines()[-1] == "2026-11-01T00:00:00-04:00,3"
        elif path in ("/pm/latest", "/pm/week"):
            assert "_utc,total_count" in utc.text and "_et,total_count" in et.text
            prefix = "Friday," if path == "/pm/latest" else ""
            assert utc.text.splitlines()[-1] == f"{prefix}2026-10-30T16:00:00+00:00,4"
            assert et.text.splitlines()[-1] == f"{prefix}2026-10-30T12:00:00-04:00,4"
        elif path in ("/pm/15min", "/tg/fetch"):
            assert utc.text.startswith("15m_bucket_start_utc,total_count")
            assert et.text.startswith("15m_bucket_start_et,total_count")
            for offset in ("-04:00", "-05:00"):
                assert f"2026-11-01T01:30:00{offset},1" in et.text
            assert utc.text.splitlines()[-1] == "2026-11-02T02:00:00+00:00,0"
        elif path in ("/pm/utc_csv", "/pm/cc_csv"):
            assert len(utc.text.splitlines()) == (5 if path == "/pm/utc_csv" else 4)
            instants = [datetime.fromisoformat(x) for x in utc.text.splitlines()[1:]]
            assert instants == sorted(instants)
            assert instants == [
                datetime.fromisoformat(x) for x in et.text.splitlines()[1:]
            ]


@pytest.mark.parametrize(("path", "tool"), [
    ("/pm/total", "total_tweet_count_pm"),
    ("/pm/data_span", "data_timespan_pm"),
])
def test_integer_mcp_results_match_http(client, path, tool):
    assert _mcp_data(tool)["result"] == int(client.get(path).text)


def test_mcp_timezone_defaults():
    tools = asyncio.run(main.mcp.list_tools())
    assert {
        tool.name for tool in tools
        if tool.inputSchema["properties"].get("utc", {}).get("default") is True
    } == set(ROUTES.values())


@pytest.mark.parametrize("path", [*ROUTES, "/", "/pm/total", "/pm/data_span"])
def test_http_media_types(client, path):
    scalar = {"/", "/pm/total", "/pm/avg_per_day", "/pm/first_tweet_date", "/pm/time_now", "/pm/data_span"}
    expected = "text/plain" if path in scalar else "text/csv"
    response = client.get(path)
    assert response.status_code == 200
    assert response.headers["content-type"] == f"{expected}; charset=utf-8"


@pytest.mark.parametrize("path", ["/pm/hour?utc=x", "/pm/week?a=7", "/pm/time_now?utc=bad", "/tg/fetch?n=0"])
def test_invalid_queries_return_plain_text(client, path):
    response = client.get(path)
    assert response.status_code == 400
    assert response.headers["content-type"] == "text/plain; charset=utf-8"
    assert response.text.startswith("invalid query:")


def test_mcp_timestamp_exports_describe_timestamp_arrays():
    tools = {tool.name: tool for tool in asyncio.run(main.mcp.list_tools())}
    for name in ("utc_csv_bytes_pm", "cc_csv_bytes_pm"):
        tool = tools[name]
        schema = tool.outputSchema["properties"]["result"]
        assert schema["type"] == "array"
        assert schema["items"]["format"] == "date-time"
