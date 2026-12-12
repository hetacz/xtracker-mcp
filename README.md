# XTracker FastMCP Agent

The FastMCP server and Starlette app expose the public `elonmusk` timeline from [Polymarket XTracker](https://xtracker.polymarket.com) as HTTP CSV exports, summary statistics and typed MCP results.

**Migrating clients** — The 12 unprefixed XTracker routes now return HTTP 404. Add `/pm` before the path (for example, `/week` becomes `/pm/week`) and append `_pm` to the corresponding MCP tool names. The PM pipeline uses its own stored history and cache, so counts can differ from the original exports. The health check at `/` and MCP transport at `/mcp` remain available. The [Telegram fallback](docs/TELEGRAM_FALLBACK.md) is disabled for both HTTP and MCP.

## Repository layout
| Path | Purpose |
| ---- | ------- |
| `main.py` | Starts MCP over stdio or exposes the Starlette app with HTTP routes and `/mcp`. |
| `src/mcp_tools.py` | Registers the 13 tools and describes when to use each one. |
| `src/mcp_contract.py` | Defines input constraints, CSV file responses, typed summaries and tool errors. |
| `src/download_polymarket.py` | Refreshes the XTracker database and cached CSVs, and serves the PM aggregations. |
| `src/download.py` | Original standalone Python downloader, no longer exposed over HTTP or MCP. |
| `src/storage.py` | Serializes access to the database, cached data and exports. |
| `src/download_tg.py` | Standalone Telegram fallback, currently disconnected from HTTP and MCP. |
| `src/sanitize.py` | Shared timestamp flooring, DST-aware bucket alignment, and aggregation utilities. |
| `downloads/` | Cached CSV artifacts; large ad-hoc exports should stay untracked. |
| `test_main.http` | Ready-to-use HTTPie/VSCode REST client snippets to poke each endpoint manually. |

## Getting started
1. Install dependencies with `uv sync` (creates `.venv/` respecting `pyproject.toml` and `uv.lock`).
2. Activate the virtual environment (`source .venv/bin/activate`) or prefix commands with `uv run`.
3. No credentials are required for Polymarket XTracker.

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

Both transports expose the same 13 tools. **Five history tools return
only the path and metadata for a complete CSV.** Refresh the client's catalog with
`tools/list`. After checking `result.isError`, read `result.structuredContent`.

| Tools | Response |
|---|---|
| `tweets_by_date_grouped_pm`, `tweets_by_week_grouped_pm`, `tweets_by_15min_grouped_pm` | CSV file with interval starts and counts |
| `utc_csv_bytes_pm`, `cc_csv_bytes_pm` | CSV file with one timestamp per post, for full or recent history |
| `tweets_by_hour_grouped_pm`, `tweets_by_weekday_grouped_pm`, `latest_counts_pm` | JSON array in `result` |
| All other tools | Single number or timestamp in `result` |

File responses contain `path`, `rows` (excluding the header), `columns`,
`timezone`, `source` and `updated_at`. Open the absolute path on the **server's
filesystem**. A Windows server returns a Windows path. Files under
`downloads/mcp/` are replaced on the next file export with the same tool,
timezone and weekly anchor. Copy the file to keep a particular version.

For example, to analyze the full 15-minute history with a local Python client,
read the CSV directly.

```python
import pandas as pd

reply = await session.call_tool("tweets_by_15min_grouped_pm", {})
if reply.isError:
    raise RuntimeError(reply.content[0].text)
counts = pd.read_csv(reply.structuredContent["path"])
```

Remove `inline`, `limit` and `cursor` from existing calls. These arguments
now return `invalid_arguments`. Clients without access to the server's
filesystem can download the CSV through the corresponding HTTP data route.

- Use `latest_counts_pm` for current Tuesday and Friday windows. Select
  the row by `weekday`. The two windows overlap.
- On a tool error, parse `result.content[0].text` as JSON for `code`,
  `message` and `retryable`.
- Calls other than `iso_time_now_pm` can write files. `updated_at` records
  the local source file's modification time. XTracker cache entries can
  be reused for five minutes.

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
writes the timestamp files in chronological order. The database keeps insertion
order, so backfilled posts can appear after more recent posts there.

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
| `/pm/15min` | Returns `15m_bucket_start_utc` or `15m_bucket_start_et`. Both files are written on each call. |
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

## Shared data lock

XT runs one data operation at a time per checkout, from the cache check
through the final export. HTTP, MCP over HTTP, stdio and the database updater
share the same lock, including across Windows and WSL. The health check,
clock and tool discovery can run while the lock is held.

A caller waits up to 30 seconds. On timeout, retry later. HTTP returns
`503` with `Retry-After: 1`. MCP returns `storage_busy` with `retryable: true`.
Restart older XT processes to pick up locking. Pause manual edits and
external scripts that write these files while XT is running.

XT creates the empty directory `historic/.xt.lock` atomically and removes it
on success or exception. A forced shutdown can leave the directory behind.
If all XT workers and updaters for this checkout have stopped on **both**
Windows and WSL, remove the empty directory with `rmdir historic/.xt.lock`
before restarting. Never remove an active lock based on its age.

## Testing
`uv run pytest` runs the offline unit and local-database suites. Live Polymarket
contract checks are excluded by default; run them explicitly with `-m live`:

```bash
uv run pytest
uv run pytest -m live tests/test_polymarket_endpoint.py
curl -s 'http://localhost:8002/pm/week?utc=1&force=1' | head
```

Stick to CSV schemas like `date_start_utc,total_count` when extending outputs so clients remain compatible.
