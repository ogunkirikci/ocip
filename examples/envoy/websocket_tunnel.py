"""WebSocket client behavior shared by the HTTP/2 and HTTP/3 smoke tests."""

import asyncio
from collections import deque

from websockets.connection import Connection, Side
from websockets.exceptions import ConnectionClosed
from websockets.frames import Close, OP_BINARY, OP_CLOSE, OP_CONT, OP_PONG, OP_TEXT


def connect_headers(scheme, authority, cookie):
    headers = [
        (":method", "CONNECT"),
        (":protocol", "websocket"),
        (":scheme", scheme),
        (":authority", authority),
        (":path", "/ws"),
        ("sec-websocket-version", "13"),
    ]
    if cookie:
        headers.append(("cookie", cookie))
    return headers


def assert_connected(response):
    assert response[":status"] == "200", response
    assert "sec-websocket-accept" not in response, response


class ExtendedWebSocket:
    def __init__(self):
        self.ws = Connection(Side.CLIENT)
        self.frames = deque()
        self.ended = False
        self.sent_end = False
        self.close_code = None
        self.data_frames = 0

    def receive_data(self, data):
        self.ws.receive_data(data)
        for frame in self.ws.events_received():
            if frame.opcode in (OP_TEXT, OP_BINARY, OP_CONT):
                self.data_frames += 1
            self.frames.append(frame)

    async def flush_ws(self):
        for data in self.ws.data_to_send():
            if data:
                await self.send_data(data)

    async def finish_sending(self):
        await self.end_stream()
        self.sent_end = True

    async def next_frame(self):
        while not self.frames:
            if self.ended:
                raise ConnectionClosed(None, None)
            await self.pump()
        frame = self.frames.popleft()
        await self.flush_ws()
        if frame.opcode == OP_CLOSE and not self.sent_end:
            await self.finish_sending()
        return frame

    async def send(self, message):
        parts = message if isinstance(message, list) else [message]
        for index, part in enumerate(parts):
            data = part.encode() if isinstance(part, str) else part
            fin = index == len(parts) - 1
            if index:
                self.ws.send_continuation(data, fin=fin)
            elif isinstance(part, str):
                self.ws.send_text(data, fin=fin)
            else:
                self.ws.send_binary(data, fin=fin)
        await self.flush_ws()

    async def recv(self):
        message = bytearray()
        kind = None
        while True:
            frame = await self.next_frame()
            if frame.opcode == OP_CLOSE:
                peer = Close.parse(frame.data)
                self.close_code = peer.code
                raise ConnectionClosed(peer, self.ws.close_sent)
            if frame.opcode in (OP_TEXT, OP_BINARY):
                kind = frame.opcode
            if frame.opcode in (OP_TEXT, OP_BINARY, OP_CONT):
                message.extend(frame.data)
                if frame.fin:
                    return message.decode() if kind == OP_TEXT else bytes(message)

    async def ping(self, payload):
        self.ws.send_ping(payload)
        await self.flush_ws()

        async def wait_pong():
            frame = await self.next_frame()
            assert (frame.opcode, frame.data) == (OP_PONG, payload), frame

        return asyncio.create_task(wait_pong())

    async def close(self):
        self.ws.send_close(1000)
        await self.flush_ws()
        await self.finish_sending()
        frame = await asyncio.wait_for(self.next_frame(), 5)
        assert frame.opcode == OP_CLOSE, frame
        self.close_code = Close.parse(frame.data).code
        while not self.ended:
            await asyncio.wait_for(self.pump(), 5)


async def verify_large_message(connect_gateway, transport):
    async with connect_gateway() as websocket:
        chunks = [b"x" * 32768, b"y" * 32768, b"z" * 32768]
        await asyncio.wait_for(websocket.send(chunks), 8)
        assert await asyncio.wait_for(websocket.recv(), 8) == b"".join(chunks)
        await websocket.close()
    print(f"Verified {transport} 96 KiB fragmented binary message in both directions")
