# XTracker FastMCP Agent

The FastMCP server and Starlette app expose the public `elonmusk` timeline from [Polymarket XTracker](https://xtracker.polymarket.com) as HTTP CSV exports, summary statistics and typed MCP results.

**Migrating clients** — The 12 unprefixed XTracker routes now return HTTP 404. Add `/pm` before the path (for example, `/week` becomes `/pm/week`) and append `_pm` to the corresponding MCP tool names. The PM pipeline uses its own stored history and cache, so counts can differ from the original exports. The health check at `/`, MCP transport at `/mcp`, and Telegram fallback at `/tg/fetch` remain available.

## Repository layout
| Path | Purpose |
| ---- | ------- |
| `main.py` | Starts MCP over stdio or exposes the Starlette app with HTTP routes and `/mcp`. |
| `src/mcp_tools.py` | Registers the 14 tools and describes when to use each one. |
| `src/mcp_contract.py` | Defines input constraints, typed responses, paging and tool errors. |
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

### MCP over stdio

Run `uv run python main.py` from the XT directory or let the MCP client start
the process. The server reads one UTF-8 JSON-RPC message per line from stdin.
It writes only MCP messages to stdout and sends diagnostics to stderr. Keep
the streams separate. The server waits for the client to initialize a session
and exits when stdin closes.

For clients that use `mcpServers`, set the directory to your XT checkout.

```json
{
  "mcpServers": {
    "xt": {
      "command": "uv",
      "args": ["run", "--directory", "C:/kod/xt", "python", "main.py"]
    }
  }
}
```

Use a path visible to the process running `uv`, such as `/mnt/c/kod/xt` in
WSL. Allow for Python startup time on mounted filesystems.

### MCP results and migration

Both transports expose the same 14 tool names. **MCP table results changed
from CSV strings to arrays.** Refresh the client's tool catalog with
`tools/list` and use each tool's `inputSchema` and `outputSchema`.
Check `result.isError` first. On success, read `result.structuredContent.result`.
On a tool error, parse `result.content[0].text` as JSON for `code`, `message`
and `retryable`.

- Use `latest_counts_pm` for current Tuesday and Friday windows. Select
  the row by `weekday`. The two windows overlap.
- The six tools with `limit` return up to 96 rows by default, newest page
  first and oldest row first within each page. Set `limit` from 1 to 200.
  Pass `next_cursor` back as `cursor` until it is null. Keep filters fixed.
- The two `*_csv_bytes_pm` tools now return arrays of timestamp strings.
  Use the HTTP endpoints for full CSV downloads.
- Calls other than `iso_time_now_pm` can write files. `updated_at` records
  the local source file's modification time. XTracker cache entries can
  be reused for five minutes. Telegram fetches on every page.

See the [contract audit](docs/ENDPOINT_CONTRACT_AUDIT.md#mcp-over-stdio)
for examples, field definitions, errors and file writes.

### HTTP and MCP over HTTP

Run `uv run uvicorn main:app --reload --port 8002` to serve the HTTP data
routes and Streamable HTTP MCP at `http://127.0.0.1:8002/mcp`.
`test_main.http` contains example requests.

## Response formats

The HTTP data routes return UTF-8 `text/csv` for tables and `text/plain` for
numbers, individual timestamps, health checks and errors. The `/mcp`
route uses Streamable HTTP with JSON-RPC messages.

Both HTTP timestamp exports run from oldest to newest by absolute time, including
during the repeated hour at the end of daylight saving time. Posts that share
a timestamp have separate rows. The last data row is the newest post in the
export. A cache hit sorts older, unordered exports in memory. A refresh also
writes the timestamp files in chronological order.

## Time zones

HTTP endpoints and MCP tools that return timestamps or calendar groups default
to **UTC**. Pass `utc=false` for US Eastern time (`America/New_York`). Timestamps
use numeric offsets such as `+00:00`, `-04:00` and `-05:00`. Invalid HTTP flags
return 400.

| Endpoint | How the timezone affects the result |
| --- | --- |
| `/pm/hour`, `/pm/weekday` | Groups posts by clock hour or weekday in the selected timezone. Averages use that calendar. |
| `/pm/avg_per_day` | Uses the same inclusive calendar days as `/pm/hour` and `/pm/date`. |
| `/pm/date` | Counts from midnight to midnight in the selected timezone. Returns `date_start_utc` or `date_start_et`. |
| `/pm/week` | Returns `week_start_utc` or `week_start_et`. Weeks still begin at noon Eastern on the selected weekday (`a=1` Tuesday, `a=4` Friday by default). |
| `/pm/latest` | Returns `window_start_utc` or `window_start_et` for the same Tuesday and Friday noon Eastern windows. |
| `/pm/15min`, `/tg/fetch` | Returns `15m_bucket_start_utc` or `15m_bucket_start_et`. Both files are written on each call. |
| `/pm/first_tweet_date`, `/pm/time_now` | Returns the first post time or the current time in the selected timezone. |
| `/pm/utc_csv`, `/pm/cc_csv` | Returns a single `timestamp` column. The full history and recent six-month selection keep the same posts in either timezone. |

For example, `/pm/date` counts UTC days and `/pm/date?utc=false` counts
Eastern days. The two series can differ. In either timezone, the daily average
is the total divided by the number of dates from the first post through today,
including partial days and days with zero posts. This equals the sum of the
24 hourly averages, subject to rounding. Empty history returns `0.0`.
The timezone has no effect on `/pm/total` or the elapsed seconds from `/pm/data_span`.

UTC hour, date, weekday, weekly and latest exports use filenames ending in
`_utc.csv` under `downloads/output/`. Eastern exports retain the original
filenames. The full and recent timestamp caches keep their existing formats.

Time series include zero-count intervals through the current interval even
when post data comes from the five-minute cache. A zero means no downloaded
posts in that interval. Weekly counts omit the initial partial week. Weekly
and 15-minute exports with no usable history remain header-only. Use
`force=true` to refresh XTracker data.

The TG fallback saves up to `n` total Telegram-linked posts, including replies, and all available source metadata to `downloads/15m/tg/raw_elonmusk_tg.csv` (`n=1000` when omitted). It then excludes replies to other users while retaining self-replies before refreshing `downloads/15m/tg/elonmusk_tg.csv` and `downloads/15m/tg/elonmusk_tg_utc.csv`, so the aggregates normally contain fewer than `n` posts. In `@elonalert`, a blank reply target denotes a self-reply; an explicit `elonmusk` target is also retained. The raw file records `included_in_15m` and `filter_reason` for auditability alongside tweet text/type, timestamps, alert delay, source links, and canonical Telegram/X URLs. HTML response bodies are not retained. The `utc` flag only selects which aggregate the HTTP route or paged MCP tool returns.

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

Stick to CSV schemas like `date_start_utc,total_count` when extending outputs so clients remain compatible.
