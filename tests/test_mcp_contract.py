"""MCP discovery, paging and error contracts with no network or production writes."""

import asyncio
import json
from datetime import datetime, timedelta, timezone

import jsonschema
import pytest
from mcp.types import CallToolResult
from starlette.testclient import TestClient

import main
from src import download_polymarket as pm, download_tg as tg


def _call(name, **args):
    return asyncio.run(main.mcp.call_tool(name, args))


def _failure(name, **args):
    reply = _call(name, **args)
    assert isinstance(reply, CallToolResult) and reply.isError
    assert reply.structuredContent is None
    error = json.loads(reply.content[0].text)
    assert set(error) == {"code", "retryable", "message"}
    assert error["message"]
    return error


@pytest.fixture
def cache(tmp_path, monkeypatch):
    file = tmp_path / "source.csv"
    file.write_text("timestamp\n2026-01-01T10:00:00.000+00:00\n")
    for name in ("CLEAN_PM_PATH", "UTC_PM_PATH", "CC_PM_PATH"):
        monkeypatch.setattr(pm, name, str(file))
    monkeypatch.setattr(pm, "_download_all_pm", lambda **kwargs: (file.read_bytes(),) * 3)
    return file


def test_discovery():
    tools = {t.name: t for t in asyncio.run(main.mcp.list_tools())}
    assert len(tools) == 14
    for name, tool in tools.items():
        assert tool.inputSchema["additionalProperties"] is False
        assert tool.annotations.readOnlyHint == (name == "iso_time_now_pm")
        assert tool.annotations.openWorldHint == (name != "iso_time_now_pm")
        jsonschema.Draft202012Validator.check_schema(tool.outputSchema)
        if "limit" in tool.inputSchema["properties"]:
            assert tool.outputSchema["properties"]["result"]["maxItems"] == 200
            assert "next_cursor" in tool.outputSchema["required"]
    anchor = tools["tweets_by_week_grouped_pm"].inputSchema["properties"]["anchor"]
    n = tools["fetch_latest_non_reply_posts_tg"].inputSchema["properties"]["n"]
    assert (anchor["minimum"], anchor["maximum"], anchor["default"]) == (0, 6, 4)
    assert (n["minimum"], n["maximum"], n["default"]) == (1, 2000, 1000)


@pytest.mark.parametrize(("tool", "args"), [
    ("tweets_by_week_grouped_pm", {"anchor": -1}),
    ("tweets_by_week_grouped_pm", {"anchor": 7}),
    ("tweets_by_week_grouped_pm", {"anchor": True}),
    ("tweets_by_week_grouped_pm", {"a": 1}),
    ("fetch_latest_non_reply_posts_tg", {"n": 0}),
    ("fetch_latest_non_reply_posts_tg", {"n": 2001}),
    ("total_tweet_count_pm", {"force": True}),
    ("iso_time_now_pm", {"utc": "false"}),
    ("utc_csv_bytes_pm", {"limit": 0}),
    ("tweets_by_15min_grouped_pm", {"limit": 201}),
    ("tweets_by_date_grouped_pm", {"cursor": "broken"}),
])
def test_bad_arguments_fail_before_fetching(tool, args, monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("invalid inputs must not cause I/O")

    monkeypatch.setattr(pm, "_download_all_pm", unexpected)
    monkeypatch.setattr(tg, "fetch_tg_posts_by_15min", unexpected)
    assert _failure(tool, **args)["code"] == "invalid_arguments"


def test_pages_preserve_duplicates_and_allow_new_posts(cache):
    times = [(datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=i // 2)).isoformat(
        timespec="milliseconds",
    ) for i in range(301)]
    cache.write_text("timestamp\n" + "\n".join(reversed(times)) + "\n")
    _, newest = _call("utc_csv_bytes_pm")
    assert newest["result"] == times[-96:]
    assert newest["total_rows"] == 301
    assert datetime.fromisoformat(newest["updated_at"]).timestamp() == pytest.approx(cache.stat().st_mtime, rel=0, abs=1e-5)
    cursor = newest["next_cursor"]
    assert cursor
    with cache.open("a") as out:
        out.write("2026-08-01T00:00:00.000+00:00\n")
    _, middle = _call("utc_csv_bytes_pm", limit=200, cursor=cursor)
    _, oldest = _call("utc_csv_bytes_pm", limit=200, cursor=middle["next_cursor"])
    assert oldest["next_cursor"] is None
    assert oldest["result"] + middle["result"] + newest["result"] == times
    assert _failure("cc_csv_bytes_pm", cursor=cursor)["code"] == "stale_cursor"
    assert _failure("utc_csv_bytes_pm", cursor=cursor, utc=False)["code"] == "stale_cursor"
    with cache.open("a") as out:
        out.write("2025-01-01T00:00:00.000+00:00\n")
    assert _failure("utc_csv_bytes_pm", cursor=cursor)["code"] == "stale_cursor"


@pytest.mark.parametrize("tool", ["utc_csv_bytes_pm", "cc_csv_bytes_pm", "total_tweet_count_pm"])
@pytest.mark.parametrize("bad", ["NA", "bad-date", "2026-01-01T12:00:00", ""])
def test_corrupt_rows_cannot_look_like_valid_results(cache, tool, bad):
    with cache.open("a") as out:
        out.write(bad + "\n")
    assert _failure(tool)["code"] == "data_error"


def test_empty_cache(cache):
    cache.write_text("timestamp\n")
    _, page = _call("utc_csv_bytes_pm")
    assert page["result"] == [] and page["next_cursor"] is None and page["total_rows"] == 0
    assert _call("total_tweet_count_pm")[1]["result"] == 0
    assert _failure("data_timespan_pm")["code"] == "no_data"
    assert _failure("iso_first_tweet_date_pm")["code"] == "no_data"


@pytest.mark.parametrize(("tool", "module", "source", "exc", "code"), [
    ("total_tweet_count_pm", pm, "_download_all_pm", pm.XTrackerFetchError, "upstream_error"),
    ("fetch_latest_non_reply_posts_tg", tg, "fetch_tg_posts_by_15min", tg.TgFetchError, "upstream_error"),
    ("total_tweet_count_pm", pm, "_download_all_pm", PermissionError, "storage_error"),
    ("total_tweet_count_pm", pm, "_download_all_pm", RuntimeError, "internal_error"),
])
def test_source_errors(tool, module, source, exc, code, monkeypatch):
    def fail(*args, **kwargs):
        raise exc("private file or provider details")

    monkeypatch.setattr(module, source, fail)
    error = _failure(tool)
    assert error["code"] == code
    assert error["retryable"] == (code == "upstream_error")
    assert "private" not in error["message"]


def test_streamable_http_mcp_success_and_recovery(cache):
    headers = {"Accept": "application/json, text/event-stream"}

    def send(method, params, request_id=None):
        body = {"jsonrpc": "2.0", "method": method, "params": params}
        if request_id is not None:
            body["id"] = request_id
        response = client.post("/mcp", headers=headers, json=body)
        if request_id is None:
            assert response.status_code == 202
            return
        assert response.status_code == 200
        if method == "initialize":
            headers["Mcp-Session-Id"] = response.headers["Mcp-Session-Id"]
        message = json.loads(next(line[6:] for line in response.text.splitlines() if line.startswith("data: ")))
        return message["result"]

    with TestClient(main.app, base_url="http://127.0.0.1:8002") as client:
        init = send("initialize", {
            "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "tests", "version": "1"},
        }, 1)
        assert "five minutes" in init["instructions"]
        send("notifications/initialized", {})
        tools = {t["name"]: t for t in send("tools/list", {}, 2)["tools"]}
        tool = "utc_csv_bytes_pm"
        invalid = send("tools/call", {"name": tool, "arguments": {"limit": -1}}, 3)
        assert invalid["isError"] and json.loads(invalid["content"][0]["text"])["code"] == "invalid_arguments"
        ok = send("tools/call", {"name": tool, "arguments": {}}, 4)
        assert not ok["isError"]
        jsonschema.validate(ok["structuredContent"], tools[tool]["outputSchema"])
        assert ok["structuredContent"]["result"] == ["2026-01-01T10:00:00.000+00:00"]
