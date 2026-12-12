# Implementation Summary: UTC and CC CSV Endpoints

This document records the original implementation. The unprefixed HTTP routes and MCP tools have since been retired. The usage examples below use the current Polymarket interfaces.

## Changes Made

### 1. Modified `src/sanitize.py`

**Function: `create_clean_timestamps_csv`**

- Changed return type from `bytes` to `tuple[bytes, bytes, bytes]`
- Now returns `(et_csv_bytes, utc_csv_bytes, cc_csv_bytes)` instead of just `et_csv_bytes`
- Updated empty CSV cases to return tuple of 3 empty CSVs
- Files are still saved to disk as before, but the function now returns all 3 streams

### 2. Modified `src/download.py`

**New function: `_download_all()`**

- Returns tuple of `(clean_csv_bytes, utc_csv_bytes, cc_csv_bytes)`
- Handles both cache hit (reads all 3 files) and cache miss (unpacks tuple from `create_clean_timestamps_csv`)
- Centralizes logic for accessing all 3 CSV variants

**Modified function: `_download()`**

- Now calls `_download_all()` and returns only the clean CSV bytes
- Maintains backward compatibility with existing code

**New function: `get_utc_csv()`**

- Returns UTC CSV bytes by calling `_download_all()` and extracting the UTC bytes
- No longer reads from file - gets bytes directly from processing pipeline

**New function: `get_cc_csv()`**

- Returns CC (recent 6 months) CSV bytes by calling `_download_all()` and extracting the CC bytes
- No longer reads from file - gets bytes directly from processing pipeline

### 3. Modified `main.py`

**Imports:**

- Added `get_utc_csv` and `get_cc_csv` to imports from `src.download`

**MCP Tools:**

- Added `utc_csv_bytes()` - Returns UTC CSV as raw bytes
- Added `cc_csv_bytes()` - Returns CC CSV (recent 6 months) as raw bytes

**HTTP Endpoints:**

- Created handlers: `utc_csv` and `cc_csv` using `_make_stream_handler()`
- Added routes:
    - `GET /utc_csv` - Returns UTC timestamps CSV
    - `GET /cc_csv` - Returns recent 6 months ET timestamps CSV

## Benefits

1. **Memory Efficiency**: No need to read from files when data is already in memory
2. **Consistency**: All 3 CSV variants (clean, UTC, CC) are generated together and cached together
3. **Flexibility**: Can choose which CSV variant to use without multiple file I/O operations
4. **API Completeness**: Both UTC and CC CSV files are now accessible via HTTP endpoints and MCP tools
5. **Pattern Consistency**: Follows the same pattern as other endpoints in the application

## Usage

### MCP Tools

With an initialized Python MCP client session, read the newest timestamp
page as an array. The tool names retain their original CSV suffix.

```python
for name in ("utc_csv_bytes_pm", "cc_csv_bytes_pm"):
    reply = await session.call_tool(name, {"limit": 96})
    if reply.isError:
        raise RuntimeError(reply.content[0].text)
    timestamps = reply.structuredContent["result"]
    older_page = reply.structuredContent["next_cursor"]
```

See the [MCP contract](ENDPOINT_CONTRACT_AUDIT.md#mcp-over-stdio) for paging
and error handling.

### HTTP Endpoints

```bash
# Get UTC CSV
curl http://localhost:8002/pm/utc_csv

# Get CC CSV (recent 6 months)
curl http://localhost:8002/pm/cc_csv
```

### Programmatic Access

```python
from src.download_polymarket import get_utc_csv_pm, get_cc_csv_pm

utc_text = get_utc_csv_pm()
cc_text = get_cc_csv_pm()
```

