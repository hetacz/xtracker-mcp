"""Serialized access to the shared history and generated files."""

import asyncio
import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest
from starlette.testclient import TestClient

import main
from src import db, download_polymarket as pm, sanitize, storage


@pytest.fixture(autouse=True)
def isolated_storage(monkeypatch, tmp_path):
    monkeypatch.setattr(storage, "LOCK_PATH", tmp_path / ".xt.lock")
    monkeypatch.setattr(db, "DB_PATH", str(tmp_path / "test.csv"))
    monkeypatch.setattr(storage, "WAIT_SECONDS", 0)


def test_process_exclusion_and_release_on_error():
    script = """
import sys
from pathlib import Path
from src import storage
storage.LOCK_PATH = Path(sys.argv[1])
storage.WAIT_SECONDS = 0
try:
    with storage.data_lock():
        print("acquired")
except storage.StorageBusy:
    print("busy")
"""

    def try_lock():
        return subprocess.check_output(
            [sys.executable, "-c", script, str(storage.LOCK_PATH)],
            text=True, cwd=Path(main.__file__).parent, timeout=15,
        ).strip()

    with pytest.raises(RuntimeError, match="failed refresh"):
        with storage.data_lock():
            with storage.data_lock():
                assert try_lock() == "busy"
            assert storage.LOCK_PATH.exists()
            raise RuntimeError("failed refresh")
    assert try_lock() == "acquired"
    assert not storage.LOCK_PATH.exists()


def test_waiting_append_reloads_history_after_first_writer(monkeypatch):
    monkeypatch.setattr(storage, "WAIT_SECONDS", 10)
    writing = Event()
    waiting = Event()
    save = db.save_database
    sleep = storage.time.sleep

    def pause_first_save(df):
        if len(df) == 1:
            writing.set()
            assert waiting.wait(5)
        save(df)

    def observe_wait(seconds):
        waiting.set()
        sleep(seconds)

    monkeypatch.setattr(db, "save_database", pause_first_save)
    monkeypatch.setattr(storage.time, "sleep", observe_wait)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(db.append_tweets, [{"id": "1", "text": "first"}])
        assert writing.wait(5)
        second = pool.submit(db.append_tweets, [{"id": "2", "text": "second"}])
        assert first.result(timeout=10) == (1, 1)
        assert second.result(timeout=10) == (2, 1)
    assert list(db.load_database()["id"]) == ["1", "2"]


@pytest.mark.parametrize("writer", ["http", "mcp"])
def test_lock_held_through_final_aggregate_and_busy_responses(writer, monkeypatch, tmp_path):
    raw = b"timestamp\n2026-01-01T10:00:00.000+00:00\n"
    monkeypatch.setattr(pm, "_download_all_pm", lambda *args, **kwargs: (raw,) * 3)
    monkeypatch.setattr(sanitize, "DOWNLOAD_OUTPUT_DIR", str(tmp_path))
    writing, release = Event(), Event()
    process = sanitize.process_by_hour

    def pause_write(*args, **kwargs):
        writing.set()
        assert release.wait(10)
        return process(*args, **kwargs)

    monkeypatch.setattr(pm if writer == "http" else sanitize, "process_by_hour", pause_write)
    client = TestClient(main.app)

    def write():
        if writer == "http":
            assert client.get("/pm/hour").status_code == 200
        else:
            _, result = asyncio.run(main.mcp.call_tool("tweets_by_hour_grouped_pm", {}))
            assert len(result["result"]) == 24

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(write)
        try:
            assert writing.wait(5)
            for path in ("/pm/total", "/pm/week"):
                response = client.get(path)
                assert response.status_code == 503
                assert response.headers["Retry-After"] == "1"
            reply = asyncio.run(main.mcp.call_tool("total_tweet_count_pm", {}))
            assert reply.isError
            error = json.loads(reply.content[0].text)
            assert error["code"] == "storage_busy" and error["retryable"] is True
            with pytest.raises(storage.StorageBusy):
                db.append_tweets([{"id": "3", "text": "busy"}])
            assert client.get("/").text == "ok!"
            assert client.get("/pm/time_now").status_code == 200
            assert asyncio.run(main.mcp.call_tool("iso_time_now_pm", {}))[1]["result"]
        finally:
            release.set()
        future.result(timeout=10)
    assert client.get("/pm/total").text == "1"
    assert not storage.LOCK_PATH.exists()
