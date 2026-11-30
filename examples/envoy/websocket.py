"""WebSocket origin and gateway assertions for the Envoy pilot."""

import argparse
import asyncio
from collections import Counter

from websockets.exceptions import ConnectionClosed
from websockets.frames import OP_BINARY, OP_CONT, OP_TEXT
from websockets.legacy.client import WebSocketClientProtocol, connect
from websockets.legacy.server import WebSocketServerProtocol, serve


GATEWAY = "ws://envoy:18080/ws"
ORIGIN = "ws://websocket-origin:18082/ws"
DATA_OPCODES = (OP_TEXT, OP_BINARY, OP_CONT)
frames = Counter()


class OriginProtocol(WebSocketServerProtocol):
    async def read_frame(self, max_size):
        frame = await super().read_frame(max_size)
        if frame.opcode in DATA_OPCODES:
            frames[self.request_headers.get("Cookie", "")] += 1
        return frame


class ClientProtocol(WebSocketClientProtocol):
    data_frames = 0

    async def read_frame(self, max_size):
        frame = await super().read_frame(max_size)
        if frame.opcode in DATA_OPCODES:
            self.data_frames += 1
        return frame


async def echo(websocket):
    async for message in websocket:
        if message == "origin-emit-blocked":
            await websocket.send(["blocked", "é", "response"])
        elif message == "origin-emit-blocked-binary":
            await websocket.send([b"blocked", "é".encode(), b"response"])
        elif isinstance(message, str) and message.startswith("audit:"):
            await websocket.send(str(frames[message.removeprefix("audit:")]))
        else:
            await websocket.send([message[:1], message[1:]] if message else message)


async def origin():
    async with serve(
        echo, "0.0.0.0", 18082, create_protocol=OriginProtocol,
        compression=None, ping_interval=None,
    ):
        await asyncio.Future()


def gateway(cookie=None):
    headers = {"Cookie": cookie} if cookie else None
    return connect(
        GATEWAY, extra_headers=headers, create_protocol=ClientProtocol,
        compression=None, ping_interval=None, close_timeout=1,
    )


async def assert_close(websocket, expected):
    try:
        message = await asyncio.wait_for(websocket.recv(), 8)
    except ConnectionClosed as error:
        assert error.code == expected, (error.code, error.reason)
    else:
        raise AssertionError(f"expected WebSocket close, received {message!r}")
    assert websocket.data_frames == 0, websocket.data_frames


async def check(connect_gateway=gateway, transport="HTTP/1.1"):
    clean_cookie = f"{transport}-clean"
    async with connect_gateway(clean_cookie) as websocket:
        pong = await websocket.ping(b"control")
        await asyncio.wait_for(pong, 5)
        for fragments, expected in [
            (["clean ", "text"], "clean text"),
            ([b"\x00\xff", b"data"], b"\x00\xffdata"),
            ("", ""),
        ]:
            await websocket.send(fragments)
            assert await asyncio.wait_for(websocket.recv(), 5) == expected
        await websocket.close()
        assert websocket.close_code == 1000, websocket.close_code

    blocked = [
        (f"{transport}-blocked-text", ["blocked", "é", "upload"]),
        (f"{transport}-blocked-binary", [b"blocked", "é".encode(), b"upload"]),
    ]
    for cookie, fragments in blocked:
        async with connect_gateway(cookie) as websocket:
            await websocket.send(fragments)
            await assert_close(websocket, 1008)

    async with connect(ORIGIN, compression=None) as websocket:
        await websocket.send(f"audit:{clean_cookie}")
        assert int(await asyncio.wait_for(websocket.recv(), 5)) >= 3
        for cookie, _ in blocked:
            await websocket.send(f"audit:{cookie}")
            assert await asyncio.wait_for(websocket.recv(), 5) == "0"

    for command in ("origin-emit-blocked", "origin-emit-blocked-binary"):
        async with connect_gateway() as websocket:
            await websocket.send(command)
            await assert_close(websocket, 1008)
    print(f"Verified {transport} WebSocket text and binary fragmentation, two-way block with zero data frames, Ping and Close")


async def unavailable(connect_gateway=gateway, transport="HTTP/1.1"):
    async with connect_gateway() as websocket:
        await websocket.send("policy service paused")
        await assert_close(websocket, 1011)
    print(f"Verified {transport} WebSocket service outage closes the connection before forwarding data")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=("origin", "check", "unavailable"))
    args = parser.parse_args()
    asyncio.run({"origin": origin, "check": check, "unavailable": unavailable}[args.scenario]())
