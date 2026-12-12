"""Complete CSV payloads must not be streamed character by character."""

import asyncio

import pytest
from starlette.requests import Request

import main


@pytest.mark.parametrize(
    ("factory", "media_type"),
    [
        (main._make_stream_handler, "text/plain"),
        (main._make_force_stream_handler, "text/csv"),
        (main._week_handler_factory, "text/csv"),
    ],
)
@pytest.mark.parametrize("payload", ["timestamp,count\nzażółć,1\n" * 100, b"timestamp,count\nnow,0\n", 0])
def test_response_preserves_payload_in_bounded_chunks(factory, media_type, payload):
    request = Request({"type": "http", "method": "GET", "path": "/", "query_string": b""})
    response = factory(lambda *args: payload)(request)

    async def read_body():
        chunks = []
        async for chunk in response.body_iterator:
            chunks.append(chunk.encode("utf-8") if isinstance(chunk, str) else chunk)
            assert len(chunks) <= 4, "A complete CSV must not use one chunk per character"
        return b"".join(chunks)

    expected = payload if isinstance(payload, bytes) else str(payload).encode("utf-8")
    assert asyncio.run(read_body()) == expected
    assert response.status_code == 200
    assert response.media_type == media_type
