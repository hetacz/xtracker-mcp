"""Public MCP schemas and the boundary between CSV files and tool results."""

import csv
import json
import logging
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Annotated, Any, Generic, Literal, TypeVar

from jsonschema import Draft202012Validator
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import CallToolResult, TextContent, Tool, ToolAnnotations
from pydantic import BaseModel, ConfigDict, Field

from src import sanitize
from src.download_polymarket import XTrackerFetchError
from src.storage import StorageBusy

logger = logging.getLogger(__name__)

Timestamp = Annotated[str, Field(
    pattern=r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?[+-]\d{2}:\d{2}$",
    json_schema_extra={"format": "date-time"},
    description="ISO 8601 timestamp with offset +00:00 for UTC or -04:00 or -05:00 for New York.",
)]
Count = Annotated[int, Field(ge=0, description="Posts counted in this group.")]
Row = TypeVar("Row")

WRITES_FILES = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=True)
CLOCK_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=False)


class Model(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class Snapshot(Model):
    source: Literal["xtracker"] = Field(description="Polymarket XTracker history for @elonmusk.")
    timezone: Literal["UTC", "America/New_York"] = Field(
        description="Time zone for timestamps and for grouping posts by hour, calendar day or weekday.",
    )
    updated_at: Timestamp | None = Field(
        description="Last write time of the source cache file, or null if unavailable. Coverage can end earlier.",
    )


class Result(Snapshot, Generic[Row]):
    result: Row


class CsvFile(Snapshot):
    path: str = Field(description="Absolute CSV path on the server. Later exports with the same settings replace it.")
    rows: int = Field(ge=0, description="Number of data rows, excluding the header.")
    columns: list[str] = Field(description="CSV column names in file order.")


class Frequency(Model):
    total_count: Count
    avg: float = Field(ge=0, description="Mean per calendar day for this hour or per occurrence of this weekday.")
    normalized: float = Field(ge=0, le=1, description="Fraction of all stored posts, zero if empty.")


class Hour(Frequency):
    hour: int = Field(ge=0, le=23, description="Hour of day in the selected time zone. Midnight is 0.")


class Weekday(Frequency):
    day: Literal["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


class Window(Model):
    weekday: Literal["Tuesday", "Friday"]
    window_start: Timestamp = Field(
        description="Most recent noon in New York on this weekday, inclusive, shown in the response time zone.",
    )
    total_count: Count


class EmptyHistory(ValueError):
    """A first post is required for this calculation."""


def read_rows(raw: bytes, columns: tuple[str, ...]) -> list[dict[str, str]]:
    reader = csv.DictReader(raw.decode().splitlines(), strict=True)
    if reader.fieldnames != list(columns):
        raise ValueError("Unexpected aggregate columns")
    return list(reader)


def export_csv(raw: bytes, snapshot: Snapshot, *, key: str, column: str) -> CsvFile:
    """Publish a complete file under the data lock, separate from the source caches."""
    columns = [column] if column == "timestamp" else [column, "total_count"]
    header = ",".join(columns).encode()
    if not raw.startswith((header + b"\n", header + b"\r\n")):
        raise ValueError("Unexpected history columns")

    directory = Path(sanitize.DOWNLOAD_DIR).resolve() / "mcp"
    directory.mkdir(parents=True, exist_ok=True)
    zone = "utc" if snapshot.timezone == "UTC" else "et"
    path = directory / f"{key}_{zone}.csv"
    # These exports contain only timestamps and counts, with one record per line.
    rows = raw.count(b"\n") - int(raw.endswith(b"\n"))
    export = CsvFile(**snapshot.model_dump(), path=str(path), rows=rows, columns=columns)
    with NamedTemporaryFile(dir=directory, delete_on_close=False) as pending:
        pending.write(raw)
        pending.close()  # Windows requires the file to be closed before replacement.
        os.replace(pending.name, path)
    return export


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
                tool.description += (
                    " Uses a five-minute cache of @elonmusk posts. XTracker refreshes can update local history and CSVs."
                )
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
