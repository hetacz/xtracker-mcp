"""Current count buckets advance even when no newer posts are available."""

import io

import pandas as pd
import pytest

from src import download, download_polymarket as pm, download_tg, sanitize


def _freeze_now(monkeypatch, now: pd.Timestamp) -> None:
    class FrozenTimestamp(pd.Timestamp):
        @classmethod
        def now(cls, tz=None):
            return now.tz_convert(tz) if tz is not None else now.tz_localize(None)

    monkeypatch.setattr(sanitize.pd, "Timestamp", FrozenTimestamp)


@pytest.fixture(autouse=True)
def isolated_exports(monkeypatch, tmp_path):
    for name in ("DOWNLOAD_OUTPUT_DIR", "DOWNLOAD_DIR_15_ET", "DOWNLOAD_DIR_15_UTC"):
        monkeypatch.setattr(sanitize, name, str(tmp_path / name))
    monkeypatch.setattr(download_tg, "TG_OUTPUT_PREFIX", str(tmp_path / "tg"))
    monkeypatch.setattr(download_tg, "TG_OUTPUT_PREFIX_UTC", str(tmp_path / "tg_utc"))


@pytest.mark.parametrize("source", ["original", "pm", "tg_et", "tg_utc"])
@pytest.mark.parametrize("day", ["2026-11-17", "2026-11-20"])
@pytest.mark.parametrize("seconds_after_noon", [-1, 0, 960])
def test_15min_endpoints_advance_without_new_posts(
    monkeypatch, tmp_path, source, day, seconds_after_noon,
):
    boundary = pd.Timestamp(f"{day}T12:00:00", tz=sanitize.ET_TZ)
    now = boundary + pd.Timedelta(seconds=seconds_after_noon)
    _freeze_now(monkeypatch, now)
    post_time = boundary - pd.Timedelta(minutes=15)
    csv_bytes = pd.DataFrame({"timestamp": [post_time.isoformat()]}).to_csv(index=False).encode()
    monkeypatch.setattr(download, "_download", lambda *args: csv_bytes)
    monkeypatch.setattr(pm, "_download_all_pm", lambda *args, **kwargs: (csv_bytes, b"", b""))
    monkeypatch.setattr(
        download_tg, "fetch_latest_non_reply_posts",
        lambda n: [("1", post_time.to_pydatetime())],
    )

    if source == "original":
        result = download.get_tweets_by_15min()
    elif source == "pm":
        result = pm.get_tweets_by_15min_pm()
    else:
        result = download_tg.fetch_tg_posts_by_15min(1, utc=source == "tg_utc")
    frame = pd.read_csv(io.StringIO(result))
    expected_last = now.tz_convert("UTC").floor("15min")

    assert pd.Timestamp(frame.iloc[-1, 0]) == expected_last
    assert frame["total_count"].sum() == 1
    assert frame.iloc[-1]["total_count"] == (1 if seconds_after_noon < 0 else 0)

    # ET/UTC companions and current Tue/Fri slices must advance as well.
    if source in ("original", "pm"):
        for timezone, suffix in (("ET", ""), ("UTC", "_utc")):
            directory = tmp_path / f"DOWNLOAD_DIR_15_{timezone}"
            for name in ("by_15min", "by_15min_recent", "by_15min_last_tue", "by_15min_last_fri"):
                saved = pd.read_csv(directory / f"{name}{suffix}.csv")
                assert pd.Timestamp(saved.iloc[-1, 0]) == expected_last
            if seconds_after_noon >= 0:
                anchor = "tue" if day == "2026-11-17" else "fri"
                current_week = pd.read_csv(directory / f"by_15min_last_{anchor}{suffix}.csv")
                assert pd.Timestamp(current_week.iloc[0, 0]) == boundary
                assert current_week["total_count"].sum() == 0


@pytest.mark.parametrize("paired", [False, True])
@pytest.mark.parametrize(
    ("first", "now", "expected"),
    [
        (
            "2026-03-08T06:45:00Z", "2026-03-08T07:15:00Z",
            ["2026-03-08T06:45:00Z", "2026-03-08T07:00:00Z", "2026-03-08T07:15:00Z"],
        ),
        (
            "2026-11-01T05:45:00Z", "2026-11-01T06:15:00Z",
            ["2026-11-01T05:45:00Z", "2026-11-01T06:00:00Z", "2026-11-01T06:15:00Z"],
        ),
    ],
)
def test_15min_zero_filling_crosses_dst(monkeypatch, tmp_path, paired, first, now, expected):
    _freeze_now(monkeypatch, pd.Timestamp(now))
    csv_bytes = f"timestamp\n{first}\n".encode()
    if paired:
        result, _ = sanitize.process_by_15min_pair(
            csv_bytes, str(tmp_path / "pair"), str(tmp_path / "pair_utc"),
        )
    else:
        result = sanitize.process_by_15min(csv_bytes)
    frame = pd.read_csv(io.BytesIO(result))

    assert pd.to_datetime(frame.iloc[:, 0], utc=True).tolist() == list(pd.to_datetime(expected))
    assert frame["total_count"].tolist() == [1, 0, 0]


@pytest.mark.parametrize("source", ["original", "pm"])
def test_date_endpoints_include_new_empty_day(monkeypatch, source):
    _freeze_now(monkeypatch, pd.Timestamp("2026-11-18T00:00:00-05:00"))
    csv_bytes = b"timestamp\n2026-11-18T04:59:00Z\n"
    monkeypatch.setattr(download, "_download", lambda *args: csv_bytes)
    monkeypatch.setattr(pm, "_download_pm", lambda *args: csv_bytes)

    result = download.get_tweets_by_date() if source == "original" else pm.get_tweets_by_date_pm(use_utc=False)
    frame = pd.read_csv(io.StringIO(result))

    assert frame["total_count"].tolist() == [1, 0]
    assert frame.iloc[-1]["date_start_et"] == "2026-11-18T00:00:00-05:00"
