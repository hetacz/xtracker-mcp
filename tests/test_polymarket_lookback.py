"""Offline coverage for explicit historical refreshes and their HTTP contract."""

from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
import requests
from starlette.testclient import TestClient

import main
from src import db, download_polymarket as pm, sanitize


def _post(when: str, text: str) -> dict[str, str]:
    timestamp = datetime.fromisoformat(when.replace("Z", "+00:00"))
    post_id = str((int(timestamp.timestamp() * 1000) - 1288834974657) << 22)
    return {"platformId": post_id, "content": text, "createdAt": when}


@pytest.fixture
def isolated_storage(monkeypatch, tmp_path):
    monkeypatch.setattr(db, "DB_PATH", str(tmp_path / "database.csv"))
    for name in ("RAW_PM_PATH", "PRE_PM_PATH", "CLEAN_PM_PATH", "UTC_PM_PATH", "CC_PM_PATH"):
        monkeypatch.setattr(pm, name, str(tmp_path / (name + ".csv")))
    for name in ("PRE_PM_PREFIX", "CLEAN_PM_PREFIX", "UTC_PM_PREFIX", "CC_PM_PREFIX"):
        monkeypatch.setattr(pm, name, getattr(pm, name.replace("PREFIX", "PATH"))[:-4])
    monkeypatch.setattr(pm, "DOWNLOAD_DIR_PM_RAW", str(tmp_path))
    for name in ("DOWNLOAD_OUTPUT_DIR", "DOWNLOAD_DIR_15_ET", "DOWNLOAD_DIR_15_UTC"):
        monkeypatch.setattr(sanitize, name, str(tmp_path / name))

    def unexpected_request(*args, **kwargs):
        pytest.fail("An offline test attempted an unmocked API request")

    monkeypatch.setattr(pm.requests, "get", unexpected_request)
    return tmp_path


@pytest.fixture
def history(isolated_storage, monkeypatch):
    posts = [
        _post("2026-05-19T12:00:00Z", "API text differs from stored text"),
        _post("2026-05-20T22:30:00Z", "Missing middle post"),
        _post("2026-05-22T12:00:00Z", "Newest stored post"),
    ]
    db.save_database(pd.DataFrame([
        {"id": posts[0]["platformId"], "text": "Preserve this stored text"},
        {"id": posts[2]["platformId"], "text": posts[2]["content"]},
    ]))
    calls = []

    def get(url, *, params, timeout):
        calls.append(dict(params))
        start = params.get("startDate", "")
        selected = [post for post in posts if post["createdAt"] >= start]
        return SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {"success": True, "data": selected},
        )

    monkeypatch.setattr(pm.requests, "get", get)
    return posts, calls


@pytest.mark.parametrize(("query", "warm_cache"), [
    ("", False), ("", True), ("?force=true", True), ("?lookback=48h", True), ("?force=true&utc=false", True),
])
def test_15min_writes_each_export_once(query, warm_cache, history, monkeypatch):
    _, calls = history
    client = TestClient(main.app)
    expected = {
        Path(directory) / f"by_15min{window}{suffix}.csv": 1
        for directory, suffix in [(sanitize.DOWNLOAD_DIR_15_ET, ""), (sanitize.DOWNLOAD_DIR_15_UTC, "_utc")]
        for window in ("", "_recent", "_last_tue", "_last_fri")
    }

    writes = Counter()
    save = sanitize.save_tweets_to_csv

    def record_write(data, path):
        if Path(path).name.startswith("by_15min"):
            writes[Path(path)] += 1
        save(data, path)

    monkeypatch.setattr(sanitize, "save_tweets_to_csv", record_write)
    if warm_cache:
        assert client.get("/pm/total").status_code == 200
        assert writes == expected  # Other refreshes still generate these exports.
        calls.clear()
        writes.clear()

    response = client.get("/pm/15min" + query)

    assert response.status_code == 200
    assert len(calls) == (0 if warm_cache and not query else 1)
    assert writes == expected
    if "utc=false" in query:
        selected = Path(sanitize.DOWNLOAD_DIR_15_ET) / "by_15min.csv"
    else:
        selected = Path(sanitize.DOWNLOAD_DIR_15_UTC) / "by_15min_utc.csv"
    assert response.content == selected.read_bytes()


def test_lookback_recovers_middle_gap_bypasses_cache_and_is_repeatable(history):
    posts, calls = history
    client = TestClient(main.app)

    assert client.get("/pm/total").text == "2"
    assert calls == [{"startDate": "2026-05-22T11:00:00.000Z"}]
    assert client.get("/pm/total").text == "2"
    assert len(calls) == 1  # The ordinary request uses the fresh cache.

    response = client.get("/pm/total?lookback=9999h")
    assert response.status_code == 200
    assert response.text == "3"
    newest = datetime(2026, 5, 22, 12, tzinfo=timezone.utc)
    expected_start = (newest - timedelta(hours=9999)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    assert calls[-1] == {"startDate": expected_start}
    assert len(calls) == 2

    assert client.get("/pm/total?lookback=9999h").text == "3"
    assert len(calls) == 3  # Explicit lookback also refreshes on repeat calls.
    stored = db.load_database().set_index("id")
    assert set(stored.index) == {post["platformId"] for post in posts}
    assert stored.loc[posts[0]["platformId"], "text"] == "Preserve this stored text"


@pytest.mark.parametrize("endpoint", [
    "hour", "date", "weekday", "week?a=1&utc=true", "latest", "15min",
    "total", "avg_per_day", "first_tweet_date", "data_span", "utc_csv", "cc_csv",
])
def test_all_pm_data_endpoints_forward_lookback(endpoint, history):
    _, calls = history
    separator = "&" if "?" in endpoint else "?"
    response = TestClient(main.app).get(f"/pm/{endpoint}{separator}lookback=48h")
    assert response.status_code == 200, response.text
    assert calls == [{"startDate": "2026-05-20T12:00:00.000Z"}]
    assert len(db.load_database()) == 3
    if endpoint.split("?", 1)[0] == "week":
        assert response.text.startswith("week_start_utc,total_count")


@pytest.mark.parametrize("value", ["", "0h", "-1h", "1.5h", "9999", "4d", "abc", "999999999999999999999h", "99999999h"])
def test_invalid_lookback_returns_400_without_fetching(value, isolated_storage):
    response = TestClient(main.app).get("/pm/total", params={"lookback": value})
    assert response.status_code == 400
    assert not Path(db.DB_PATH).exists()


@pytest.mark.parametrize("endpoint", [
    "hour", "date", "weekday", "week", "15min", "total", "avg_per_day",
    "first_tweet_date", "time_now", "data_span", "utc_csv", "cc_csv",
])
def test_retired_routes_are_missing_even_with_lookback(endpoint):
    response = TestClient(main.app).get(f"/{endpoint}?lookback=48h", follow_redirects=False)
    assert response.status_code == 404


@pytest.mark.parametrize("payload", [
    {"success": False, "data": []},
    {"success": True},
    {"success": True, "data": {}},
    None,
])
def test_failed_api_response_does_not_report_success_or_rewrite_data(payload, history, monkeypatch):
    client = TestClient(main.app)
    assert client.get("/pm/total").text == "2"
    tracked = [Path(db.DB_PATH), Path(pm.RAW_PM_PATH), Path(pm.CLEAN_PM_PATH)]
    before = {path: path.read_bytes() for path in tracked}
    monkeypatch.setattr(pm.requests, "get", lambda *args, **kwargs: SimpleNamespace(
        raise_for_status=lambda: None, json=lambda: payload,
    ))
    response = client.get("/pm/total?lookback=9999h")
    assert response.status_code == 500
    assert {path: path.read_bytes() for path in tracked} == before


def test_transport_error_does_not_report_success(history, monkeypatch):
    before = Path(db.DB_PATH).read_bytes()

    def fail(*args, **kwargs):
        raise requests.Timeout("provider timeout")

    monkeypatch.setattr(pm.requests, "get", fail)
    response = TestClient(main.app).get("/pm/hour?lookback=48h")
    assert response.status_code == 500
    assert response.headers["content-type"] == "text/plain; charset=utf-8"
    assert Path(db.DB_PATH).read_bytes() == before


def test_empty_database_explicit_lookback_uses_current_utc(isolated_storage, monkeypatch):
    fixed = datetime(2026, 6, 1, 12, tzinfo=timezone.utc)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed.astimezone(tz)

    calls = []
    monkeypatch.setattr(pm, "datetime", Clock)
    monkeypatch.setattr(pm, "fetch_tweets_from_api", lambda start, end: calls.append((start, end)) or [])
    assert pm.fetch_and_update_database(lookback_hours=48) == (0, 0)
    assert calls == [("2026-05-30T12:00:00.000Z", None)]


def test_explicit_start_date_still_supported_and_conflicting_lookback_rejected(history):
    _, calls = history
    assert pm.fetch_and_update_database(start_date="2026-05-20T00:00:00.000Z") == (3, 1)
    assert calls == [{"startDate": "2026-05-20T00:00:00.000Z"}]
    with pytest.raises(ValueError, match="automatic start-date detection"):
        pm.fetch_and_update_database(start_date="2026-05-20", lookback_hours=48)
    with pytest.raises(ValueError, match="automatic start-date detection"):
        pm.fetch_and_update_database(auto_detect_start=False, lookback_hours=48)
    assert len(calls) == 1
