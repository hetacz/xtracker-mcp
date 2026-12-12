import io

import pandas as pd
import pytest

from src import sanitize


WINDOW_CASES = [
    pytest.param(
        "2026-09-08T02:09:24.712879-04:00",
        6,
        "2026-03-08T03:00:00-04:00",
        id="spring-gap",
    ),
    pytest.param(
        "2027-05-01T01:30:00-04:00",
        6,
        "2026-11-01T01:30:00-04:00",
        id="autumn-overlap",
    ),
    pytest.param(
        "2026-08-08T02:09:24.712-04:00",
        6,
        "2026-02-08T02:09:24.712-05:00",
        id="ordinary-offset-change",
    ),
    pytest.param(
        "2026-08-31T12:34:56.789-04:00",
        6,
        "2026-02-28T12:34:56.789-05:00",
        id="month-end",
    ),
    pytest.param(
        "2026-04-08T02:09:24.712879-04:00",
        1,
        "2026-03-08T03:00:00-04:00",
        id="custom-month-count",
    ),
]


def _freeze_now(monkeypatch, now: str) -> None:
    current = pd.Timestamp(now)

    class FrozenTimestamp(pd.Timestamp):
        @classmethod
        def now(cls, tz=None):
            return current.tz_convert(tz) if tz is not None else current.tz_localize(None)

    monkeypatch.setattr(sanitize.pd, "Timestamp", FrozenTimestamp)


@pytest.fixture(autouse=True)
def _isolate_exports(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(sanitize, "DOWNLOAD_DIR_15_ET", str(tmp_path / "15m_et"))
    monkeypatch.setattr(sanitize, "DOWNLOAD_DIR_15_UTC", str(tmp_path / "15m_utc"))


@pytest.mark.parametrize(("now", "months", "cutoff"), WINDOW_CASES)
def test_clean_timestamps_recent_window(monkeypatch, tmp_path, now, months, cutoff):
    _freeze_now(monkeypatch, now)
    cutoff_utc = pd.Timestamp(cutoff).tz_convert("UTC")
    timestamps = [
        cutoff_utc - pd.Timedelta(milliseconds=1),
        cutoff_utc,
        cutoff_utc + pd.Timedelta(milliseconds=1),
        cutoff_utc + pd.Timedelta(hours=1),
    ]
    ids = [
        str(((timestamp.value // 1_000_000) - sanitize.TWITTER_EPOCH_MS) << 22)
        for timestamp in timestamps
    ]
    input_csv = pd.DataFrame({"id": ids}).to_csv(index=False).encode()

    outputs = sanitize.create_clean_timestamps_csv(
        input_csv,
        str(tmp_path / "clean"),
        str(tmp_path / "utc"),
        str(tmp_path / "recent"),
        trim_to_months=months,
    )

    for name, output, expected in zip(
        ("clean", "utc", "recent"), outputs, (timestamps, timestamps, timestamps[1:])
    ):
        assert (tmp_path / f"{name}.csv").read_bytes() == output
        frame = pd.read_csv(io.BytesIO(output))
        assert list(frame.columns) == ["timestamp"]
        assert pd.to_datetime(frame["timestamp"], utc=True).tolist() == expected


@pytest.mark.parametrize(("now", "months", "cutoff"), WINDOW_CASES)
def test_15min_recent_window(monkeypatch, tmp_path, now, months, cutoff):
    _freeze_now(monkeypatch, now)
    first_bucket = pd.Timestamp(cutoff).tz_convert("UTC").floor("15min")
    buckets = [
        first_bucket - pd.Timedelta(minutes=15),
        first_bucket,
        first_bucket + pd.Timedelta(minutes=15),
        first_bucket + pd.Timedelta(hours=1),
    ]
    input_csv = pd.DataFrame({"timestamp": buckets}).to_csv(index=False).encode()

    sanitize.process_by_15min(input_csv, months=months, include_empty=False)

    for directory, column, suffix in (
        ("15m_et", "15m_bucket_start_et", ""),
        ("15m_utc", "15m_bucket_start_utc", "_utc"),
    ):
        for name, expected in (("by_15min", buckets), ("by_15min_recent", buckets[1:])):
            frame = pd.read_csv(tmp_path / directory / f"{name}{suffix}.csv")
            assert list(frame.columns) == [column, "total_count"]
            assert pd.to_datetime(frame[column], utc=True).tolist() == expected
            assert frame["total_count"].tolist() == [1] * len(expected)


@pytest.mark.parametrize("input_csv", [b"id\n", b"text\npost\n", b"id\ninvalid\n"])
def test_clean_timestamps_empty_or_invalid_ids(tmp_path, input_csv):
    outputs = sanitize.create_clean_timestamps_csv(
        input_csv,
        str(tmp_path / "clean"),
        str(tmp_path / "utc"),
        str(tmp_path / "recent"),
    )

    for name, output in zip(("clean", "utc", "recent"), outputs, strict=True):
        assert output.splitlines() == [b"timestamp"]
        assert (tmp_path / f"{name}.csv").read_bytes() == output


def test_timestamp_files_order_backfilled_posts_by_instant_across_dst(monkeypatch, tmp_path):
    _freeze_now(monkeypatch, "2026-11-02T00:01:00-05:00")
    # 01:45 EDT is earlier than 01:15 EST. Two distinct posts share a millisecond.
    earlier = pd.Timestamp("2026-11-01T01:45:00.123-04:00")
    later = pd.Timestamp("2026-11-01T01:15:00.456-05:00")
    older = pd.Timestamp("2026-01-01T00:00:00-05:00")
    ids = [
        ((ts.value // 1_000_000 - sanitize.TWITTER_EPOCH_MS) << 22) + i
        for i, ts in enumerate((later, earlier, older, earlier))
    ]
    outputs = sanitize.create_clean_timestamps_csv(
        pd.DataFrame({"id": ids}).to_csv(index=False).encode(),
        str(tmp_path / "clean"), str(tmp_path / "utc"), str(tmp_path / "recent"),
        write_15min=False,
    )
    for name, output in zip(("clean", "utc", "recent"), outputs):
        assert (tmp_path / f"{name}.csv").read_bytes() == output
        expected = [earlier, earlier, later] if name == "recent" else [older, earlier, earlier, later]
        actual = pd.to_datetime(pd.read_csv(io.BytesIO(output))["timestamp"], utc=True)
        assert actual.tolist() == expected
