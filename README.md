# XTracker FastMCP Agent

The FastMCP server and Starlette app expose the public `elonmusk` timeline from [Polymarket XTracker](https://xtracker.polymarket.com) as CSV aggregates and summary statistics.

**Migrating clients** — The 12 unprefixed XTracker routes now return HTTP 404. Add `/pm` before the path (for example, `/week` becomes `/pm/week`) and append `_pm` to the corresponding MCP tool names. The PM pipeline uses its own stored history and cache, so counts can differ from the original exports. The health check at `/`, MCP transport at `/mcp`, and Telegram fallback at `/tg/fetch` remain available.

## Repository layout
| Path | Purpose |
| ---- | ------- |
| `main.py` | Entry point that wires the FastMCP server and the Starlette app, registers MCP tools, and exposes HTTP routes such as `/pm/hour`, `/pm/week`, and `/pm/latest`. |
| `src/download_polymarket.py` | Refreshes the XTracker database and cached CSVs, and serves the PM aggregations. |
| `src/download.py` | Original standalone Python downloader, no longer exposed over HTTP or MCP. |
| `src/download_tg.py` | Fetches a fixed total of recent posts from public `@elonalert`, filters external replies, and writes raw plus paired ET/UTC 15-minute CSVs. |
| `src/sanitize.py` | Shared timestamp flooring, DST-aware bucket alignment, and aggregation utilities. |
| `downloads/` | Cached CSV artifacts; large ad-hoc exports should stay untracked. |
| `test_main.http` | Ready-to-use HTTPie/VSCode REST client snippets to poke each endpoint manually. |

## Getting started
1. Install dependencies with `uv sync` (creates `.venv/` respecting `pyproject.toml` and `uv.lock`).
2. Activate the virtual environment (`source .venv/bin/activate`) or prefix commands with `uv run`.
3. No credentials are required for Polymarket XTracker or public Telegram.

## Running the services
- **MCP tools**: `uv run fastmcp dev main:mcp` exposes the suite documented in `main.py` (e.g., `tweets_by_hour_grouped_pm`, `cc_csv_bytes_pm`). Use this mode when integrating with local LLM tooling.
- **HTTP façade**: `uv run uvicorn main:app --reload --port 8002` hosts the same functionality at `/pm/hour`, `/pm/date`, `/pm/week?utc=1`, `/pm/15min`, and `/tg/fetch?n=1000&utc=false`. `test_main.http` contains request templates for curl/VSCode REST clients.

Both servers stream plain CSV or numeric text, so they are safe to `curl` or pipe into spreadsheets.

Time-based count series include empty intervals through the current interval:

- `/pm/date` runs through today, starting each day at midnight ET.
- `/pm/week` runs through the current anchored week, starting at noon ET
  (`a=1` for Tuesday, `a=4` for Friday, the default), matching `/pm/latest`.
- `/pm/15min` and `/tg/fetch` run through the current quarter hour,
  including zero-count intervals in ET/UTC files and Tuesday/Friday slices.
- `/pm/hour` and `/pm/weekday` cover all 24 hours or seven
  weekdays, with zero counts for categories without posts.

For series with valid history, rollover uses the current time even when post
data comes from the five-minute cache; `force=true` refreshes the post data on
XTracker routes. A zero means no downloaded posts in that interval. CSV schemas
and initial partial-week trimming are unchanged; weekly and 15-minute exports
with no usable history remain header-only. Raw timestamp exports contain only
actual posts.

The TG fallback saves exactly `n` total Telegram-linked posts, including replies, and all available source metadata to `downloads/15m/tg/raw_elonmusk_tg.csv` (`n=1000` when omitted). It then excludes replies to other users while retaining self-replies before refreshing `downloads/15m/tg/elonmusk_tg.csv` and `downloads/15m/tg/elonmusk_tg_utc.csv`, so the aggregates normally contain fewer than `n` posts. In `@elonalert`, a blank reply target denotes a self-reply; an explicit `elonmusk` target is also retained. The raw file records `included_in_15m` and `filter_reason` for auditability alongside tweet text/type, timestamps, alert delay, source links, and canonical Telegram/X URLs. HTML response bodies are not retained. The `utc` flag only selects which aggregate the HTTP/MCP call returns.

See [Telegram fallback pipeline](docs/TELEGRAM_FALLBACK.md) for the complete source, filtering, bucketing, schema, and comparison contract.

## Backfilling older XTracker posts

The `/pm/*` data endpoints accept an optional `lookback` query parameter with a
positive whole number of hours, for example:

```text
http://127.0.0.1:8002/pm/latest?lookback=9999h
http://127.0.0.1:8002/pm/utc_csv?lookback=9999h
http://127.0.0.1:8002/pm/week?a=4&utc=true&lookback=9999h
```

The range starts that many hours before the newest post stored in
`historic/elonmusk_db.csv`; an empty database uses current UTC time instead.
Supplying `lookback` bypasses the five-minute cache, so `force=true` is not
required. With no `lookback`, refreshes retain the normal one-hour overlap and
cache behavior. `/pm/time_now` does not fetch data and does not use this option.

A refresh appends previously unseen IDs and preserves existing rows, including
posts no longer returned by the API. Repeating the request does not duplicate
IDs. All returned posts are considered for insertion: a wide backfill can also
add historical replies that differ from settled market counts. It does not
apply per-market eligibility rules. Recovery is limited to the history XTracker
currently returns. Upstream errors fail the request instead of reporting a
successful refresh from old data.

## Development workflow
- Follow standard PEP 8 style with 4-space indentation and fully typed public callables.
- Prefer `logging.getLogger(__name__)` over ad-hoc prints when adding diagnostics.
- Keep sanitizing logic in helpers (usually in `src/sanitize.py`) to stay unit-testable.
- When adding new aggregates, pair them with fixtures plus malformed-input coverage under `tests/` and verify via `uv run pytest`.

## File locking requirement
CSV refreshes write into `downloads/` while HTTP/MCP requests may read the same files. The current pipeline assumes serialized execution; simultaneous invocations (e.g., a cron refresh overlapping with live requests) can corrupt the CSVs mid-write. Before deploying into anything multi-tenant or scheduling overlapping runs, introduce a file-locking mechanism—`fasteners.InterProcessLock`, `fcntl`, or an OS-specific lock file—to guard every read-modify-write cycle in `src/download.py` and `src/download_polymarket.py`. Until locking lands, avoid running multiple writers in parallel and prefer staging updates via a single process.

## Testing
`uv run pytest` runs the offline unit and local-database suites. Live Polymarket
contract checks are excluded by default; run them explicitly with `-m live`:

```bash
uv run pytest
uv run pytest -m live tests/test_polymarket_endpoint.py
curl -s 'http://localhost:8002/pm/week?utc=1&force=1' | head
```

Stick to CSV schemas like `date_start_et,total_count` when extending outputs so clients remain compatible.
