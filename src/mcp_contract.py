"""Public MCP schemas and the boundary between CSV files and tool results."""

import csv
import hashlib
import json
import logging
from typing import Annotated, Any, Generic, Literal, TypeVar

from jsonschema import Draft202012Validator
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import CallToolResult, TextContent, Tool, ToolAnnotations
from pydantic import BaseModel, ConfigDict, Field

from src.download_polymarket import XTrackerFetchError
from src.storage import StorageBusy

logger = logging.getLogger(__name__)

DEFAULT_LIMIT = 96
MAX_LIMIT = 200
CURSOR_PATTERN = r"^[1-9][0-9]{0,11}\.[0-9a-f]{24}$"
Limit = Annotated[int, Field(
    ge=1, le=MAX_LIMIT, description="Maximum rows. The first page ends at the newest row.",
)]
Cursor = Annotated[str, Field(
    pattern=CURSOR_PATTERN,
)]
PageCursor = Annotated[Cursor | None, Field(
    description="Pass next_cursor to read older rows with the same tool and filters.",
)]
Timestamp = Annotated[str, Field(
    pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?[+-]\d{2}:\d{2}$",
    json_schema_extra={"format": "date-time"},
    description="ISO 8601 timestamp with a numeric UTC offset.",
)]
Count = Annotated[int, Field(ge=0, description="Posts counted in this group.")]
Row = TypeVar("Row")

WRITES_FILES = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=True)
CLOCK_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=False)


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class Snapshot(Model):
    source: Literal["xtracker"]
    timezone: Literal["UTC", "America/New_York"]
    updated_at: Timestamp | None = Field(
        description="Local source file write time, null if unavailable. Coverage can end earlier.",
    )


class Result(Snapshot, Generic[Row]):
    result: Row


class Page(Snapshot, Generic[Row]):
    result: list[Row] = Field(max_length=MAX_LIMIT, description="Selected rows, oldest first.")
    total_rows: int = Field(ge=0, description="Rows in the complete series before pagination.")
    next_cursor: Cursor | None = Field(description="Older page token, or null at the beginning.")


class Frequency(Model):
    total_count: Count
    avg: float = Field(ge=0, description="Mean per occurrence, including zero-count days.")
    normalized: float = Field(ge=0, le=1, description="Fraction of all stored posts, zero if empty.")


class Hour(Frequency):
    hour: int = Field(ge=0, le=23, description="Local clock hour in the selected timezone.")


class Weekday(Frequency):
    day: Literal["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


class Bucket(Model):
    bucket_start: Timestamp = Field(description="Inclusive start. The next interval starts a new bucket.")
    total_count: Count


class Window(Model):
    weekday: Literal["Tuesday", "Friday"]
    window_start: Timestamp = Field(description="Most recent occurrence of this weekday at noon Eastern.")
    total_count: Count


class StaleCursor(ValueError):
    """The requested historical prefix has changed."""


class EmptyHistory(ValueError):
    """A first post is required for this calculation."""


def _cursor(key: str, lines: list[str], end: int) -> str:
    # Bind the cursor to the unreturned prefix, allowing newer rows to arrive.
    digest = hashlib.sha256(key.encode() + b"\n" + "\n".join(lines[:end]).encode())
    return f"{end}.{digest.hexdigest()[:24]}"


def read_rows(raw: bytes, columns: tuple[str, ...]) -> list[dict[str, str]]:
    reader = csv.DictReader(raw.decode().splitlines(), strict=True)
    if reader.fieldnames != list(columns):
        raise ValueError("Unexpected aggregate columns")
    return list(reader)


def history_page(
    raw: bytes, snapshot: Snapshot, *, key: str, column: str, limit: int, cursor: str | None,
) -> Page[Bucket] | Page[Timestamp]:
    """Page the full chronological export without serializing every row into MCP."""
    header, *lines = raw.decode().splitlines()
    timestamps = column == "timestamp"
    if header != (column if timestamps else f"{column},total_count"):
        raise ValueError("Unexpected history columns")
    key = f"{snapshot.source}/{key}/{snapshot.timezone}"
    end = len(lines)
    if cursor:
        end = int(cursor.split(".")[0])
        if end > len(lines) or _cursor(key, lines, end) != cursor:
            raise StaleCursor
    start = max(0, end - limit)
    fields = dict(
        **snapshot.model_dump(), total_rows=len(lines),
        next_cursor=_cursor(key, lines, start) if start else None,
    )
    if timestamps:
        return Page[Timestamp](result=lines[start:end], **fields)
    rows = [
        Bucket(bucket_start=instant, total_count=int(count))
        for instant, count in csv.reader(lines[start:end], strict=True)
    ]
    return Page[Bucket](result=rows, **fields)


def _error(code: str, message: str, *, retryable: bool = False) -> CallToolResult:
    payload = {"code": code, "message": message, "retryable": retryable}
    return CallToolResult(isError=True, content=[TextContent(type="text", text=json.dumps(payload))])


class XTrackerMCP(FastMCP):
    """Enforce advertised inputs before any I/O and give both transports the same errors."""

    async def list_tools(self) -> list[Tool]:
        tools = await super().list_tools()
        for tool in tools:
            tool.inputSchema["additionalProperties"] = False
            if tool.name.endswith("_pm") and tool.annotations == WRITES_FILES:
                tool.description += " Uses a five-minute XTracker cache. Refreshes can update local history and CSVs."
        return tools

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> Any:
        tool = next((t for t in await self.list_tools() if t.name == name), None)
        if tool is None:
            return _error("invalid_arguments", "Unknown tool. Request tools/list for available names.")
        error = next(Draft202012Validator(tool.inputSchema).iter_errors(arguments), None)
        if error:
            field = ".".join(map(str, error.path)) or "arguments"
            if error.validator == "additionalProperties":
                allowed = ", ".join(tool.inputSchema["properties"]) or "none"
                return _error("invalid_arguments", f"Unexpected argument. Allowed arguments are {allowed}.")
            if error.validator in ("minimum", "maximum", "type"):
                return _error("invalid_arguments", f"Expected {field} {error.validator} {error.validator_value}.")
            return _error("invalid_arguments", f"Invalid {field}. Check the tool's input schema.")

        try:
            return await super().call_tool(name, arguments)
        except ToolError as exc:
            cause = exc.__cause__ or exc
            if isinstance(cause, StaleCursor):
                return _error("stale_cursor", "History or filters changed. Restart without a cursor.")
            if isinstance(cause, EmptyHistory):
                return _error("no_data", "No stored post is available to establish the first timestamp.")
            if isinstance(cause, StorageBusy):
                return _error("storage_busy", str(cause), retryable=True)
            if isinstance(cause, XTrackerFetchError):
                return _error("upstream_error", "The source could not be refreshed. Retry later.", retryable=True)
            logger.exception("MCP tool %s failed", name)
            if isinstance(cause, OSError):
                return _error("storage_error", "Could not read or write local files. Check storage and permissions.")
            if isinstance(cause, (ValueError, KeyError, csv.Error, OverflowError)):
                return _error("data_error", "Invalid local data. Check the source files and refresh the cache.")
            return _error("internal_error", "Unexpected server error. Check server logs.")
