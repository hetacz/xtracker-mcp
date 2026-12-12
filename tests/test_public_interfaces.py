"""Public interfaces after retirement of the original XTracker exports."""

import asyncio
import json
import sys

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from starlette.testclient import TestClient

import main


def test_health_and_mcp_transport_remain_available():
    client = TestClient(main.app)
    assert client.get("/").text == "ok!"
    assert client.post("/").text == "ok!"
    assert any(route.path == "/mcp" for route in main.app.routes)
    assert client.get("/pm/time_now").status_code == 200


def test_telegram_fallback_is_disabled():
    assert TestClient(main.app).get("/tg/fetch").status_code == 404
    response = asyncio.run(main.mcp.call_tool("fetch_latest_non_reply_posts_tg", {}))
    assert response.isError and json.loads(response.content[0].text)["code"] == "invalid_arguments"


def test_mcp_lists_only_polymarket_tools():
    tools = asyncio.run(main.mcp.list_tools())
    assert {tool.name for tool in tools} == {
        "tweets_by_hour_grouped_pm", "tweets_by_date_grouped_pm",
        "tweets_by_weekday_grouped_pm", "tweets_by_week_grouped_pm",
        "tweets_by_15min_grouped_pm", "latest_counts_pm", "total_tweet_count_pm",
        "avg_tweets_per_day_pm", "iso_first_tweet_date_pm", "iso_time_now_pm",
        "data_timespan_pm", "utc_csv_bytes_pm", "cc_csv_bytes_pm",
    }


def test_mcp_stdio_serves_tools_with_clean_stdout(tmp_path):
    server = StdioServerParameters(command=sys.executable, args=[main.__file__], cwd=tmp_path)
    errors = []

    async def record_protocol_errors(message):
        if isinstance(message, Exception):
            errors.append(message)

    async def check_stdio():
        async with (
            asyncio.timeout(90),
            stdio_client(server) as streams,
            ClientSession(*streams, message_handler=record_protocol_errors) as session,
        ):
            info = await session.initialize()
            assert info.serverInfo.name == "xtracker-mcp"
            tools = await session.list_tools()
            assert {t.name for t in tools.tools} == {t.name for t in await main.mcp.list_tools()}
            invalid = await session.call_tool("tweets_by_week_grouped_pm", {"anchor": 7})
            assert invalid.isError
            assert json.loads(invalid.content[0].text)["code"] == "invalid_arguments"
            reply = await session.call_tool("iso_time_now_pm", {})
            assert not reply.isError
            assert reply.content[0].text.endswith("+00:00")
            assert reply.structuredContent == {"result": reply.content[0].text}

    asyncio.run(check_stdio())
    assert not errors
