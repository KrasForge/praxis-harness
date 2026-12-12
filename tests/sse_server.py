"""Tiny HTTP server that answers each POST with the next scripted SSE stream and records request bodies."""

import asyncio
import json


class SSEServer:
    def __init__(self, streams):
        self.streams = list(streams)
        self.bodies = []
        self.server = None

    async def __aenter__(self):
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.url = f"http://127.0.0.1:{self.server.sockets[0].getsockname()[1]}"
        return self

    async def __aexit__(self, *exc):
        self.server.close()

    async def _handle(self, reader, writer):
        head = await reader.readuntil(b"\r\n\r\n")
        length = next(int(line.split(b":")[1]) for line in head.split(b"\r\n") if line.lower().startswith(b"content-length"))
        self.bodies.append(json.loads(await reader.readexactly(length)))
        events = self.streams.pop(0)
        payload = "".join(f"event: {name}\ndata: {json.dumps(data) if not isinstance(data, str) else data}\n\n"
                          for name, data in events).encode()
        writer.write(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: "
                     + str(len(payload)).encode() + b"\r\nconnection: close\r\n\r\n" + payload)
        await writer.drain()
        writer.close()


def anthropic_stream(text="", tool=None, usage=None):
    usage = usage or {"input_tokens": 10, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}
    events = [("message_start", {"type": "message_start", "message": {"usage": {**usage, "output_tokens": 1}}})]
    index = 0
    if text:
        events += [("content_block_start", {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                   ("content_block_delta", {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text[:3]}}),
                   ("content_block_delta", {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": text[3:]}})]
        index = 1
    if tool:
        name, call_id, arguments = tool
        raw = json.dumps(arguments)
        events += [("content_block_start", {"type": "content_block_start", "index": index,
                                            "content_block": {"type": "tool_use", "id": call_id, "name": name, "input": {}}}),
                   ("content_block_delta", {"type": "content_block_delta", "index": index, "delta": {"type": "input_json_delta", "partial_json": raw[:5]}}),
                   ("content_block_delta", {"type": "content_block_delta", "index": index, "delta": {"type": "input_json_delta", "partial_json": raw[5:]}})]
    events += [("message_delta", {"type": "message_delta", "usage": {"output_tokens": 7}}), ("message_stop", {"type": "message_stop"})]
    return events
