import io

import pandas as pd
import pytest

from src import sanitize
from src.sanitize import ET_TZ, process_by_week


def _make_csv(timestamps: list[str]) -> bytes:
    df = pd.DataFrame({"id": [str(10 + i) for i in range(len(timestamps))], "timestamp": timestamps})
    return df.to_csv(index=False).encode("utf-8")


def _read_output(csv_bytes: bytes) -> pd.DataFrame:
    df = pd.read_csv(io.BytesIO(csv_bytes))
    if "week_start_et" in df.columns:
        df["week_start_et"] = pd.to_datetime(df["week_start_et"], utc=True).dt.tz_convert(ET_TZ)
    if "week_start_utc" in df.columns:
        df["week_start_utc"] = pd.to_datetime(df["week_start_utc"])
    return df


def test_process_by_week_trims_initial_partial_week(tmp_path):
    timestamps = [
        "2024-05-22T18:00:00Z",  # midweek start, should be dropped
        "2024-05-25T18:00:00Z",  # first full week
        "2024-05-31T18:00:00Z",  # next week
    ]
    csv_bytes = _make_csv(timestamps)

    output_prefix = tmp_path / "by_week"
    result = process_by_week(csv_bytes, output_prefix=str(output_prefix))
    df = _read_output(result)

    expected_first_anchor = pd.Timestamp("2024-05-24T12:00:00", tz=ET_TZ)
    dropped_anchor = pd.Timestamp("2024-05-17T12:00:00", tz=ET_TZ)
    assert df["week_start_et"].min() == expected_first_anchor
    assert not (df["week_start_et"] == dropped_anchor).any()

    counts = dict(zip(df["week_start_et"], df["total_count"]))
    assert counts[expected_first_anchor] == 1
    assert counts[pd.Timestamp("2024-05-31T12:00:00", tz=ET_TZ)] == 1
    assert df["total_count"].sum() == 2


def test_process_by_week_keeps_full_first_week(tmp_path):
    timestamps = [
        "2024-05-24T16:00:00Z",  # aligns with anchor start (Fri noon ET)
        "2024-05-25T15:00:00Z",
    ]
    csv_bytes = _make_csv(timestamps)

    output_prefix = tmp_path / "by_week_full"
    result = process_by_week(csv_bytes, output_prefix=str(output_prefix))
    df = _read_output(result)

    expected_anchor = pd.Timestamp("2024-05-24T12:00:00", tz=ET_TZ)
    assert (df["week_start_et"] == expected_anchor).any()

    counts = dict(zip(df["week_start_et"], df["total_count"]))
    assert counts[expected_anchor] == 2


def test_process_by_week_outputs_utc(tmp_path):
    timestamps = [
        "2024-05-24T16:00:00Z",
        "2024-05-31T16:00:00Z",
    ]
    csv_bytes = _make_csv(timestamps)

    output_prefix = tmp_path / "by_week_fri_utc"
    result = process_by_week(csv_bytes, output_prefix=str(output_prefix), use_utc=True)
    df = _read_output(result)

    assert "week_start_utc" in df.columns
    first_anchor_utc = pd.Timestamp("2024-05-24T16:00:00+00:00")
    assert (df["week_start_utc"] == first_anchor_utc).any()
    counts = dict(zip(df["week_start_utc"], df["total_count"]))
    assert counts[first_anchor_utc] == 1


def _freeze_now(monkeypatch, now: pd.Timestamp) -> None:
    class FrozenTimestamp(pd.Timestamp):
        @classmethod
        def now(cls, tz=None):
            return now.tz_convert(tz) if tz is not None else now.tz_localize(None)

    monkeypatch.setattr(sanitize.pd, "Timestamp", FrozenTimestamp)


@pytest.mark.parametrize(
    ("anchor", "previous", "current"),
    [
        (1, "2026-11-10T12:00:00-05:00", "2026-11-17T12:00:00-05:00"),
        (4, "2026-11-13T12:00:00-05:00", "2026-11-20T12:00:00-05:00"),
    ],
)
@pytest.mark.parametrize("seconds_after_noon", [-1, 0, 60, 960])
@pytest.mark.parametrize("use_utc", [False, True])
def test_week_rollover_matches_latest_with_no_new_posts(
    monkeypatch, tmp_path, anchor, previous, current, seconds_after_noon, use_utc,
):
    boundary = pd.Timestamp(current)
    _freeze_now(monkeypatch, boundary + pd.Timedelta(seconds=seconds_after_noon))
    csv_bytes = _make_csv([previous, (boundary - pd.Timedelta(minutes=1)).isoformat()])
    column = "week_start_utc" if use_utc else "week_start_et"

    result = process_by_week(
        csv_bytes,
        output_prefix=str(tmp_path / "week"),
        anchor_weekday=anchor,
        use_utc=use_utc,
    )
    weekly = _read_output(result)
    latest = pd.read_csv(io.BytesIO(sanitize.process_last_week_counts(
        csv_bytes, anchor, output_prefix=None,
    )))
    rolled_over = seconds_after_noon >= 0
    expected_start = boundary if rolled_over else pd.Timestamp(previous)
    expected_count = 0 if rolled_over else 2

    assert weekly.iloc[-1][column] == expected_start
    assert weekly.iloc[-1]["total_count"] == expected_count
    assert weekly["total_count"].tolist() == ([2, 0] if rolled_over else [2])
    assert pd.Timestamp(latest.iloc[0]["window_start_et"]) == expected_start
    assert latest.iloc[0]["total_count"] == expected_count


@pytest.mark.parametrize(
    ("first", "current", "expected"),
    [
        (
            "2026-03-03T17:00:00Z", "2026-03-17T12:01:00-04:00",
            ["2026-03-03T17:00:00Z", "2026-03-10T16:00:00Z", "2026-03-17T16:00:00Z"],
        ),
        (
            "2026-10-27T16:00:00Z", "2026-11-10T12:01:00-05:00",
            ["2026-10-27T16:00:00Z", "2026-11-03T17:00:00Z", "2026-11-10T17:00:00Z"],
        ),
    ],
)
def test_trailing_empty_weeks_keep_local_noon_across_dst(
    monkeypatch, tmp_path, first, current, expected,
):
    _freeze_now(monkeypatch, pd.Timestamp(current))
    result = process_by_week(
        _make_csv([first]),
        output_prefix=str(tmp_path / "week"),
        anchor_weekday=1,
        use_utc=True,
    )
    weekly = _read_output(result)

    assert weekly["week_start_utc"].tolist() == list(pd.to_datetime(expected, utc=True))
    assert weekly["total_count"].tolist() == [1, 0, 0]


def test_week_rollover_counts_first_post_at_noon(monkeypatch, tmp_path):
    _freeze_now(monkeypatch, pd.Timestamp("2026-11-17T12:01:00-05:00"))
    result = process_by_week(
        _make_csv(["2026-11-10T17:00:00Z", "2026-11-17T17:00:00Z"]),
        output_prefix=str(tmp_path / "week"),
        anchor_weekday=1,
    )
    weekly = _read_output(result)

    assert weekly["total_count"].tolist() == [1, 1]
    assert weekly.iloc[-1]["week_start_et"] == pd.Timestamp("2026-11-17T17:00:00Z")


def test_week_can_still_omit_empty_weeks(monkeypatch, tmp_path):
    _freeze_now(monkeypatch, pd.Timestamp("2026-11-17T12:01:00-05:00"))
    result = process_by_week(
        _make_csv(["2026-11-10T17:00:00Z"]),
        output_prefix=str(tmp_path / "week"),
        anchor_weekday=1,
        include_empty=False,
    )
    weekly = _read_output(result)

    assert weekly["total_count"].tolist() == [1]
    assert weekly.iloc[-1]["week_start_et"] == pd.Timestamp("2026-11-10T17:00:00Z")


@pytest.mark.parametrize("timestamps", [[], ["invalid"]])
def test_week_without_valid_history_preserves_empty_schema(tmp_path, timestamps):
    result = process_by_week(
        _make_csv(timestamps), output_prefix=str(tmp_path / "week"),
    )

    assert result.splitlines() == [b"week_start_et,total_count"]
