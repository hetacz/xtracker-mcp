"""MCP discovery, CSV exports and error contracts with no network or production writes."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import jsonschema
import pytest
from mcp.types import CallToolResult
from starlette.testclient import TestClient

import main
from src import download_polymarket as pm, mcp_contract, sanitize


FILE_TOOLS = {
    "tweets_by_date_grouped_pm", "tweets_by_week_grouped_pm", "tweets_by_15min_grouped_pm",
    "utc_csv_bytes_pm", "cc_csv_bytes_pm",
}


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
    monkeypatch.setattr(sanitize, "DOWNLOAD_DIR", str(tmp_path))
    monkeypatch.setattr(sanitize, "DOWNLOAD_OUTPUT_DIR", str(tmp_path / "output"))
    return file


def test_discovery():
    tools = {t.name: t for t in asyncio.run(main.mcp.list_tools())}
    assert len(tools) == 13
    for name, tool in tools.items():
        assert tool.inputSchema["additionalProperties"] is False
        assert tool.annotations.readOnlyHint == (name == "iso_time_now_pm")
        assert tool.annotations.openWorldHint == (name != "iso_time_now_pm")
        jsonschema.Draft202012Validator.check_schema(tool.outputSchema)
        inputs = tool.inputSchema["properties"]
        assert {"inline", "limit", "cursor"}.isdisjoint(inputs)
        if name in FILE_TOOLS:
            assert set(inputs) == ({"utc", "anchor"} if name == "tweets_by_week_grouped_pm" else {"utc"})
            assert "path" in tool.description and "inline" not in tool.description
            fields = {"path", "rows", "columns", "source", "updated_at", "timezone"}
            assert set(tool.outputSchema["properties"]) == set(tool.outputSchema["required"]) == fields
            assert tool.outputSchema["additionalProperties"] is False
    anchor = tools["tweets_by_week_grouped_pm"].inputSchema["properties"]["anchor"]
    assert (anchor["minimum"], anchor["maximum"], anchor["default"]) == (0, 6, 4)


def test_discovery_explains_timezone_effects():
    tools = {tool.name: tool for tool in asyncio.run(main.mcp.list_tools())}
    calendar_tools = {
        "tweets_by_hour_grouped_pm", "tweets_by_date_grouped_pm",
        "tweets_by_weekday_grouped_pm", "avg_tweets_per_day_pm",
    }
    for name, tool in tools.items():
        if name != "iso_time_now_pm":
            assert "timestamp" in tool.outputSchema["properties"]["timezone"]["description"].lower()
        if name in {"total_tweet_count_pm", "data_timespan_pm"}:
            assert "utc" not in tool.inputSchema["properties"]
            continue

        utc = tool.inputSchema["properties"]["utc"]
        assert utc["default"] is True
        help_text = utc["description"]
        assert "UTC" in help_text and "America/New_York" in help_text
        assert "true" in help_text and "false" in help_text
        effect = "calendar" if name in calendar_tools else "display"
        assert effect in help_text.lower(), name

    for name in ("tweets_by_week_grouped_pm", "latest_counts_pm"):
        assert "noon" in tools[name].description.lower()
        assert "16:00 UTC" in tools[name].description and "17:00 UTC" in tools[name].description


@pytest.mark.parametrize(("tool", "args"), [
    ("tweets_by_week_grouped_pm", {"anchor": -1}),
    ("tweets_by_week_grouped_pm", {"anchor": 7}),
    ("tweets_by_week_grouped_pm", {"anchor": True}),
    ("tweets_by_week_grouped_pm", {"a": 1}),
    ("total_tweet_count_pm", {"force": True}),
    ("iso_time_now_pm", {"utc": "false"}),
    ("utc_csv_bytes_pm", {"path": "somewhere.csv"}),
    ("latest_counts_pm", {"inline": True}),
    *((name, args) for name in sorted(FILE_TOOLS) for args in (
        {"inline": True}, {"inline": False}, {"limit": 96}, {"cursor": None},
    )),
])
def test_bad_arguments_fail_before_fetching(tool, args, monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("invalid inputs must not cause I/O")

    monkeypatch.setattr(pm, "_download_all_pm", unexpected)
    assert _failure(tool, **args)["code"] == "invalid_arguments"


def test_export_preserves_duplicates_without_sending_rows(cache):
    times = [(datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=i // 2)).isoformat(
        timespec="milliseconds",
    ) for i in range(301)]
    cache.write_text("timestamp\n" + "\n".join(reversed(times)) + "\n")
    text, export = _call("utc_csv_bytes_pm")
    assert set(export) == {"source", "updated_at", "timezone", "path", "columns", "rows"}
    assert json.loads(text[0].text) == export
    assert export["rows"] == len(times)
    assert export["columns"] == ["timestamp"]
    assert Path(export["path"]).read_text().splitlines() == ["timestamp", *times]
    assert cache.read_text().splitlines() == ["timestamp", *reversed(times)]
    assert len(text) == 1
    assert datetime.fromisoformat(export["updated_at"]).timestamp() == pytest.approx(
        cache.stat().st_mtime, rel=0, abs=1e-5,
    )


def test_export_paths_separate_datasets_anchors_and_zones(cache):
    paths = [
        Path(_call(name, **args)[1]["path"])
        for name, args in [
            ("utc_csv_bytes_pm", {}), ("cc_csv_bytes_pm", {}),
            ("utc_csv_bytes_pm", {"utc": False}), ("cc_csv_bytes_pm", {"utc": False}),
            ("tweets_by_week_grouped_pm", {"anchor": 1}), ("tweets_by_week_grouped_pm", {"anchor": 4}),
        ]
    ]
    assert len(set(paths)) == len(paths)
    assert all(p.parent == cache.parent / "mcp" and p.is_file() for p in paths)


def test_failed_export_preserves_previous_file(cache, monkeypatch):
    _, original = _call("utc_csv_bytes_pm")
    path = Path(original["path"])
    previous = path.read_bytes()
    cache.write_text("timestamp\n")

    def denied(*args):
        raise PermissionError("locked destination")

    with monkeypatch.context() as patch:
        patch.setattr(mcp_contract.os, "replace", denied)
        assert _failure("utc_csv_bytes_pm")["code"] == "storage_error"
    assert path.read_bytes() == previous
    assert list(path.parent.iterdir()) == [path]
    _, replacement = _call("utc_csv_bytes_pm")
    assert replacement["path"] == original["path"] and replacement["rows"] == 0
    assert path.read_text() == "timestamp\n"


@pytest.mark.parametrize("tool", ["utc_csv_bytes_pm", "cc_csv_bytes_pm", "total_tweet_count_pm"])
@pytest.mark.parametrize("bad", ["NA", "bad-date", "2026-01-01T12:00:00", ""])
def test_corrupt_rows_cannot_look_like_valid_results(cache, tool, bad):
    with cache.open("a") as out:
        out.write(bad + "\n")
    assert _failure(tool)["code"] == "data_error"
    if tool in FILE_TOOLS:
        assert not (cache.parent / "mcp").exists()


def test_empty_cache(cache):
    cache.write_text("timestamp\n")
    _, export = _call("utc_csv_bytes_pm")
    assert export["rows"] == 0 and Path(export["path"]).read_text() == "timestamp\n"
    assert _call("total_tweet_count_pm")[1]["result"] == 0
    assert _failure("data_timespan_pm")["code"] == "no_data"
    assert _failure("iso_first_tweet_date_pm")["code"] == "no_data"


@pytest.mark.parametrize(("exc", "code"), [
    (pm.XTrackerFetchError, "upstream_error"),
    (PermissionError, "storage_error"),
    (RuntimeError, "internal_error"),
])
def test_source_errors(exc, code, monkeypatch):
    def fail(*args, **kwargs):
        raise exc("private file or provider details")

    monkeypatch.setattr(pm, "_download_all_pm", fail)
    error = _failure("total_tweet_count_pm")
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
        invalid = send("tools/call", {"name": tool, "arguments": {"inline": True}}, 3)
        assert invalid["isError"] and json.loads(invalid["content"][0]["text"])["code"] == "invalid_arguments"
        ok = send("tools/call", {"name": tool, "arguments": {}}, 4)
        assert not ok["isError"]
        jsonschema.validate(ok["structuredContent"], tools[tool]["outputSchema"])
        export = ok["structuredContent"]
        assert json.loads(ok["content"][0]["text"]) == export
        assert Path(export["path"]).read_bytes() == cache.read_bytes()
        assert export["rows"] == 1 and "result" not in export
