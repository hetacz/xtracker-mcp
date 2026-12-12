# XT endpoint contract audit

**Current contract, December 12, 2026.** XT exposes 13 PM routes, the health
check and the MCP transport. Both MCP transports list 13 tools. The Telegram
fallback is disabled. `/tg/fetch` returns 404 and `fetch_latest_non_reply_posts_tg`
is absent from discovery.

The sample values come from the 06:45–06:46 UTC HTTP audit. A separate
[MCP check](#mcp-over-stdio) verified the updated tools on both transports at 07:26 UTC.
Independent counts matched in UTC and US Eastern time (ET). The
[malformed-cache limitation](#malformed-cache-limitation) was reproducible
with injected values only.

The audit ran the working tree through Starlette’s in-process HTTP client with
live XTracker and Telegram requests before Telegram was disabled. A forced
refresh of a temporary database copy added no new IDs. The copy held **37,838 posts** through
`2026-12-12T05:03:00.791+00:00`. Counts describe stored posts. A zero means
no matching posts were available locally. Neither a successful refresh nor
a count establishes complete coverage or eligibility for a particular market.

## HTTP and MCP contracts

Use GET for data routes. Successful requests returned HTTP 200 with
`charset=utf-8`. **UTC is the default.** Pass `utc=false` for `America/New_York`.
Timestamps use ISO 8601 numeric offsets (`+00:00`, `-04:00`, `-05:00`).

### Tables

HTTP returns `text/csv`. Counts below describe the complete HTTP responses
excluding the header. See the
[MCP response shapes](#mcp-response-shapes) for typed results and paging.

| GET route | Default CSV header | Rows | MCP tool |
|---|---|---:|---|
| `/pm/hour` | `hour,total_count,avg,normalized` | 24 | `tweets_by_hour_grouped_pm` |
| `/pm/date` | `date_start_utc,total_count` | 969 | `tweets_by_date_grouped_pm` |
| `/pm/weekday` | `day,total_count,avg,normalized` | 7 | `tweets_by_weekday_grouped_pm` |
| `/pm/week` | `week_start_utc,total_count` | 139 | `tweets_by_week_grouped_pm` |
| `/pm/latest` | `weekday,window_start_utc,total_count` | 2 | `latest_counts_pm` |
| `/pm/15min` | `15m_bucket_start_utc,total_count` | 92,866 | `tweets_by_15min_grouped_pm` |
| `/pm/utc_csv` | `timestamp` | 37,838 | `utc_csv_bytes_pm` |
| `/pm/cc_csv` | `timestamp` | 6,587 | `cc_csv_bytes_pm` |

With `utc=false`, timestamp columns ending in `_utc` change to `_et`. The
`timestamp`, `hour` and `day` headers keep their names.

### Single values

HTTP returns `text/plain` with no CSV header or JSON wrapper.

| GET route | Observed body | MCP tool | MCP result type |
|---|---|---|---|
| `/pm/total` | `37838` | `total_tweet_count_pm` | Integer |
| `/pm/avg_per_day` | `39.04850361197111` | `avg_tweets_per_day_pm` | Number |
| `/pm/first_tweet_date` | `2024-04-18T22:41:57.697000+00:00` | `iso_first_tweet_date_pm` | String |
| `/pm/time_now` | `2026-12-12T06:45:24.071839+00:00` | `iso_time_now_pm` | String |
| `/pm/data_span` | `83577806` | `data_timespan_pm` | Integer |

`/pm/data_span` measures whole seconds from the earliest stored post to the
request. `/pm/time_now` reads the clock without fetching data. Clock readings and
elapsed seconds advance between calls. Offline comparisons use a fixed clock.

### Health, transport and retired routes

- `GET /` and `POST /` returned HTTP 200 with `ok!` as `text/plain`.
- `POST /mcp` accepted JSON-RPC with `Accept: application/json, text/event-stream`.
  Initialization negotiated protocol `2025-06-18`. The client reused the
  `Mcp-Session-Id` header, sent the initialized notification, listed tools and called all
  13 PM tools. Results included text and a typed `structuredContent.result`.
- `GET /mcp` without accepting `text/event-stream` returned HTTP 406 with a
  JSON-RPC error. The MCP transport retains its own response formats.
- All 12 retired unprefixed XTracker routes returned HTTP 404 without redirects.

### MCP over stdio

Run `uv run python main.py` from the repository root or use the
[client configuration](../README.md#mcp-over-stdio). Each UTF-8 line on
stdin or stdout contains one JSON-RPC message. Diagnostics go to stderr.
Send `initialize`, wait for the reply, then send `notifications/initialized`.
Use `tools/list` to discover names, argument constraints, output schemas
and file-write hints. Streamable HTTP exposes the same contracts.

**Example request after initialization**

```json
{"jsonrpc":"2.0","method":"tools/call","params":{"name":"latest_counts_pm","arguments":{}},"id":7}
```

**Observed `result.structuredContent` from stdout**, formatted for readability

```json
{
  "source": "xtracker",
  "timezone": "UTC",
  "updated_at": "2026-12-12T07:26:30.962440+00:00",
  "result": [
    {
      "weekday": "Tuesday",
      "window_start": "2026-12-08T17:00:00+00:00",
      "total_count": 160
    },
    {
      "weekday": "Friday",
      "window_start": "2026-12-11T17:00:00+00:00",
      "total_count": 50
    }
  ]
}
```

### MCP response shapes

**Migration for CSV clients.** The 13 PM tools retain their names. Eight table
tools now return typed JSON arrays in `result.structuredContent.result`.
Refresh the tool catalog and remove CSV parsing from MCP callers. HTTP
data routes still provide full CSV exports. The two `*_csv_bytes_pm` names
remain for compatibility.

Check the JSON-RPC reply's `result.isError` first. The table describes the
inner `result` field of the success object. All tools except the server clock
also report `source` (`xtracker`), `timezone` (`UTC` or
`America/New_York`) and `updated_at`. That timestamp records the local
source file's modification time or null when unavailable. The cache can be
newer than the last observed post. Coverage can be incomplete.

| MCP tool | Inner result | Paged |
|---|---|---|
| `tweets_by_hour_grouped_pm` | 24 objects with `hour` (0–23), `total_count`, `avg`, `normalized` | No |
| `tweets_by_weekday_grouped_pm` | Seven objects with `day` (Monday–Sunday), `total_count`, `avg`, `normalized` | No |
| `latest_counts_pm` | Two objects with `weekday`, `window_start`, `total_count`. The two windows overlap. | No |
| `tweets_by_date_grouped_pm`, `tweets_by_week_grouped_pm` | Objects with `bucket_start` and `total_count` | Yes |
| `tweets_by_15min_grouped_pm` | Objects with `bucket_start` and `total_count` | Yes |
| `utc_csv_bytes_pm`, `cc_csv_bytes_pm` | Timestamp strings at millisecond precision, one per post | Yes |
| `total_tweet_count_pm`, `data_timespan_pm` | Integer post count or elapsed seconds | No |
| `avg_tweets_per_day_pm` | Number of posts per inclusive calendar day | No |
| `iso_first_tweet_date_pm`, `iso_time_now_pm` | ISO 8601 timestamp string with numeric offset | No |

The numeric columns match the HTTP definitions below. MCP field names stay
the same in either timezone. Use JSON booleans for `utc` and integers for
`anchor` (0–6) and `limit` (1–200). Extra keys are rejected.
MCP has no `force` or `lookback` arguments.

### MCP paging and freshness

- A paged result contains `total_rows` for the whole series and `next_cursor`
  for older rows. Omit `cursor` to get the newest page. Each page is sorted
  oldest first, with 96 rows by default. Prepend each earlier page when
  reassembling a chronological series. Stop when `next_cursor` is null.
- Pass the returned token unchanged as `cursor` with the same tool, timezone
  and anchor. You may change `limit`. The token checks
  the remaining older rows. Newer posts can arrive without shifting the
  page boundary. Duplicate timestamps are preserved across pages.
- Paging bounds the reply. Each call still processes the complete series
  and can write files. PM uses its five-minute cache.
- In the 07:26 UTC check, the default 15-minute response returned 96 of
  92,868 buckets in **15,661 bytes** over stdio. The previous all-history
  response used 5,386,650 bytes. The next page ended exactly one quarter
  hour before the first page began.

### MCP tool errors

When `result.isError` is true, parse `result.content[0].text` as JSON.
The success object is absent. A rejected week anchor of 7 returned this
payload on both transports.

```json
{"code":"invalid_arguments","message":"Expected anchor maximum 6.","retryable":false}
```

| Code | Client action |
|---|---|
| `invalid_arguments` | Correct the input using `tools/list`. Schema validation runs before fetching. |
| `stale_cursor` | Restart the query without the cursor. The filters or older rows changed. |
| `no_data` | No first post is available to calculate the first date or elapsed time. |
| `upstream_error` | Retry the source refresh later. Sets `retryable` to true. |
| `storage_busy` | Another data operation held the lock for the entire wait. Retry later. Sets `retryable` to true. |
| `data_error` | Check the cache and refresh invalid data. |
| `storage_error` | Check local file access and available storage. |
| `internal_error` | Inspect server logs. |

Before Telegram was disabled, the 07:26 UTC check called all 13 PM tools and
the temporary fallback on both transports using an isolated copy of the PM cache.
Both catalogs matched, all success objects validated against their schemas,
and both sessions recovered after invalid arguments and injected corrupt
timestamps. The server closed cleanly on stdin EOF.

## HTTP parameters and errors

| HTTP parameter | Applies to | Contract |
|---|---|---|
| `utc` | All data routes above except `/pm/total` and `/pm/data_span` | Defaults to true. The same 11 MCP tools accept a Boolean `utc`. |
| `a` | `/pm/week` | Anchor weekday from 0 (Monday) to 6 (Sunday). Defaults to 4 (Friday). MCP uses `anchor`. |
| `force` | All PM data routes except `/pm/time_now` | Defaults to false. True bypasses the five-minute cache. HTTP only. |
| `lookback` | Same as `force` | A positive whole number of hours such as `48h`. Forces a refresh starting that far before the newest stored post, or before now for an empty database. HTTP only. |

Boolean query parameters accept `true`, `1`, `yes`, `on` and `false`, `0`, `no`,
`off`, ignoring case. A lookback changes how far back XT fetches. The returned
aggregates still use the stored history. A normal refresh overlaps the newest
stored post by one hour.

Invalid values for supported parameters returned **400** with `text/plain`
and an `invalid query:` prefix. Examples included `a=7`, `force=nope`,
`lookback=2d` and `utc=bad`. Unsupported parameters can be ignored.
For example, `/pm/time_now?force=oops&lookback=0` returned 200. A POST to
`/pm/hour` returned **405**. Offline transport-error tests verified that a
failed XTracker refresh returns **500** with a plain-text error.

HTTP and MCP data calls share a [lock](../README.md#shared-data-lock)
through the last CSV write. After 30 seconds of waiting, HTTP returns **503**
with `Retry-After: 1` and MCP returns a retryable `storage_busy` error.
The health check, clock and tool discovery do not require the lock.

## How to interpret the results

### Calendar counts and averages

`/pm/hour`, `/pm/weekday` and `/pm/date` group posts in the selected timezone.
Changing the timezone can move posts between buckets. December 12 had 18 posts
in the UTC day and one in the Eastern day at the time of this audit.

The calendar period includes the first post’s date, today and all intervening
dates, even days with zero posts. This run covered 969 dates in both zones.
`/pm/avg_per_day` returned 37,838 divided by 969, matching the sum of all 24
hourly averages. Empty history produces a daily average of zero.

**First two hourly rows.** Hours run from 0 to 23. Each `avg` divides that
hour’s count by the number of calendar days. `normalized` gives the fraction
of all stored posts.

```csv
hour,total_count,avg,normalized
0,1343,1.3859649122807018,0.035493419313917224
1,1355,1.3983488132094943,0.03581056081188223
```

**First weekday row.** Rows run from Monday through Sunday. The denominator
for `avg` is the number of occurrences of that weekday. `normalized` still
uses all stored posts.

```csv
day,total_count,avg,normalized
Monday,5229,37.891304347826086,0.13819440773825256
```

**First two daily rows.** Days start at midnight in the selected timezone.

```csv
date_start_utc,total_count
2024-04-18T00:00:00+00:00,5
2024-04-19T00:00:00+00:00,17
```

### Weekly and latest counts

The market windows always begin at **noon Eastern**. UTC labels therefore
show 16:00 during daylight saving time and 17:00 during standard time.
Changing `utc` preserves these windows and their counts.

`/pm/week` drops the initial partial week and includes the current incomplete
week. With Friday as the anchor it returned 139 rows totaling 37,826 posts,
excluding the first 12. With `a=1` it returned 138 Tuesday rows totaling
37,755 posts, excluding the first 83.

```csv
week_start_utc,total_count
2024-04-19T16:00:00+00:00,101
2024-04-26T16:00:00+00:00,73
```

**Complete `/pm/latest` response.** Each row counts from the most recent
occurrence of its weekday at noon Eastern through the request. The windows
overlap. Do not add them together. Both counts matched the final rows of the
corresponding weekly series.

```csv
weekday,window_start_utc,total_count
Tuesday,2026-12-08T17:00:00+00:00,160
Friday,2026-12-11T17:00:00+00:00,50
```

The same request with `utc=false` returned the following rows.

```csv
weekday,window_start_et,total_count
Tuesday,2026-12-08T12:00:00-05:00,160
Friday,2026-12-11T12:00:00-05:00,50
```

### Quarter-hour counts

`/pm/15min` covers the full history through the current quarter hour, filling
empty intervals with zero. The default response matched `utc=true` byte for
byte. Its last row was `2026-12-12T06:45:00+00:00,0`. The Eastern response
ended with `2026-12-12T01:45:00-05:00,0`.

```csv
15m_bucket_start_utc,total_count
2024-04-18T22:30:00+00:00,2
2024-04-18T22:45:00+00:00,1
```

### Individual timestamps

`/pm/utc_csv` returns the full history. `/pm/cc_csv` returns the trailing six
calendar months selected in Eastern time at cache refresh. Both contain
one timestamp per post with millisecond precision. Neither includes IDs,
post text or counts. `utc=false` changes the display timezone for either
export, including `/pm/utc_csv`.

XT orders valid timestamps by instant, oldest first, and preserves multiple
posts at the same instant. Both exports ended with
`2026-12-12T05:03:00.791+00:00`. The full history began with these rows.

```csv
timestamp
2024-04-18T22:41:57.697+00:00
2024-04-18T22:43:32.774+00:00
```

The six-month export began with these rows.

```csv
timestamp
2026-06-12T06:19:00.126+00:00
2026-06-12T07:11:47.785+00:00
```

## CSV writes and caching

**A GET can write files even on a cache hit.** The table counts CSV writes
for a successful request with usable history. It excludes the historical
database and raw JSON. Cache-hit counts and the forced 15-minute refresh
were measured in this audit. Other refresh totals follow from the shared
refresh path and each route’s own exports.

| Request | Cache hit | Refresh | Files generated by the route |
|---|---:|---:|---|
| `/pm/hour`, `/pm/date`, `/pm/weekday`, `/pm/week` | 1 | 14 | One selected aggregate in `downloads/output/` |
| `/pm/latest` | 8 | 21 | One Tuesday/Friday summary and all seven weekly UTC files |
| `/pm/15min` | 8 | 13 | Full, recent, last Tuesday and last Friday series, each in ET and UTC |
| `/pm/total`, `/pm/avg_per_day`, `/pm/first_tweet_date`, `/pm/data_span`, `/pm/utc_csv`, `/pm/cc_csv` | 0 | 13 | Shared refresh files only |
| `/pm/time_now`, `/` | 0 | — | No refresh |

A PM cache hit requires all five files in `downloads/polymarket_main/` to be
less than five minutes old. A normal refresh writes raw, preprocessed, clean,
UTC and recent timestamp CSVs there, plus eight 15-minute files under
`downloads/15m/`. The forced `/pm/15min` call wrote each of those 13 CSVs
**exactly once**. The refresh also saved a raw JSON response. New IDs cause
an additional write to `historic/elonmusk_db.csv`.

UTC summary filenames end in `_utc.csv` under `downloads/output/`. Eastern
summaries retain the unsuffixed names. Older unordered timestamp caches are
sorted in memory on read. Refreshes persist sorted timestamp files. MCP tools
use the same data pipeline and lock.

## Verification and remaining risk

The audit derived timestamps independently from stored X post IDs, compared
all hourly, weekday, daily and quarter-hour counts, and checked both Tuesday
and Friday weekly series and latest windows in UTC and ET. It also checked the
order and membership of both timestamp exports. **No discrepancies were found
in the real data examined.**

The six findings from the earlier audit are resolved for valid data. The tests check
the HTTP media types, timestamp ordering, UTC selection, calendar averages,
MCP descriptions and numeric offsets. Windows and WSL each passed **203 offline
tests** with five live checks excluded. Coverage includes input bounds, HTTP and MCP
parity, schema validation, page continuity, malformed input, concurrent writers,
lock timeouts and error recovery. A separate check on the mounted checkout
confirmed that a lock held by Windows excluded WSL and vice versa.

### Backfilled timestamps and precision

A later offline check used a copy of the 37,846-post database. The old full
timestamp cache matched database insertion order. Its final post was at
`2026-12-12T07:28:51.604+00:00`, while the newest post was at
`2026-12-12T07:58:55.903+00:00`. Appending older posts can produce this
order. Row order alone cannot identify who wrote them.

With network fetching disabled, a refresh of the copy produced 37,846 full
and 6,593 recent timestamps. All rows matched the sorted instants derived
from post IDs. HTTP and MCP agreed on the newest page in both timezones.
The database copy remained byte-for-byte unchanged.

Five posts fell exactly on a second. The raw `created_at` column omitted
fractional digits for those posts. The generated timestamp caches used
three fractional digits throughout, including `.000` for whole seconds.

### Malformed-cache limitation

**The HTTP limitation was reproduced only with synthetic input.** No malformed or missing
timestamps were found in the working cache or the earlier 37,837-post audit
snapshot. Git excludes generated CSVs, so overwritten versions cannot be
checked from repository history.

The HTTP timestamp exporters and the new MCP tools handle invalid
timestamps differently. MCP validates the complete selected timestamp cache
before aggregating or paging, including rows outside the requested page.

| Injected value | HTTP result for a valid request | MCP result |
|---|---|---|
| `bad-date` | 400 with an `invalid query:` message | `data_error` with `isError=true` |
| `NA` | 200 with `NaT` as the final row | `data_error` with `isError=true` |

HTTP clients using the newest timestamp as a cutoff should validate the final
record before saving it. The [export parser](../src/sanitize.py) still
handles invalid values differently from the aggregation parser.
