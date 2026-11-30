"""Exercise real RFC 8441 streams through Envoy with an HTTP/2 client."""

import argparse
import asyncio
import ssl
from contextlib import asynccontextmanager
from functools import partial

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.events import DataReceived, ResponseReceived, StreamEnded, StreamReset
from websockets.exceptions import ConnectionClosed

from websocket import check, unavailable
from websocket_tunnel import ExtendedWebSocket, assert_connected, connect_headers, verify_large_message

HOST = "envoy"
PORT = 18083
TLS_PORT = 18084
TRANSPORT = "HTTP/2 Extended CONNECT"
GATEWAY_CA = "/gateway-ca/ca.pem"


class Tunnel(ExtendedWebSocket):
    def __init__(self, reader, writer):
        super().__init__()
        self.reader = reader
        self.writer = writer
        self.h2 = H2Connection(config=H2Configuration(header_encoding="ascii"))
        self.stream = self.h2.get_next_available_stream_id()
        self.response = None

    async def start(self, cookie, scheme, authority):
        self.h2.initiate_connection()
        await self.write_h2()
        while self.h2.remote_settings.enable_connect_protocol != 1:
            await self.pump()
        self.h2.send_headers(self.stream, connect_headers(scheme, authority, cookie))
        await self.write_h2()
        while self.response is None:
            await self.pump()
        assert_connected(self.response)

    async def write_h2(self):
        self.writer.write(self.h2.data_to_send())
        await self.writer.drain()

    async def pump(self):
        data = await self.reader.read(16384)
        if not data:
            raise ConnectionClosed(None, None)
        for event in self.h2.receive_data(data):
            if isinstance(event, ResponseReceived) and event.stream_id == self.stream:
                self.response = dict(event.headers)
            elif isinstance(event, DataReceived) and event.stream_id == self.stream:
                self.h2.acknowledge_received_data(event.flow_controlled_length, self.stream)
                self.receive_data(event.data)
            elif isinstance(event, (StreamEnded, StreamReset)) and event.stream_id == self.stream:
                self.ended = True
        await self.write_h2()

    async def send_data(self, data):
        remaining = memoryview(data)
        while remaining:
            window = self.h2.local_flow_control_window(self.stream)
            if window <= 0:
                await self.pump()
                if self.ended:
                    raise ConnectionClosed(None, None)
                continue
            size = min(window, self.h2.max_outbound_frame_size, len(remaining))
            self.h2.send_data(self.stream, remaining[:size].tobytes())
            await self.write_h2()
            remaining = remaining[size:]

    async def end_stream(self):
        self.h2.end_stream(self.stream)
        await self.write_h2()


@asynccontextmanager
async def gateway(cookie=None, *, tls=None):
    port = TLS_PORT if tls else PORT
    reader, writer = await asyncio.wait_for(asyncio.open_connection(HOST, port, ssl=tls), 5)
    try:
        if tls:
            connection = writer.get_extra_info("ssl_object")
            assert connection is not None and connection.selected_alpn_protocol() == "h2"
        tunnel = Tunnel(reader, writer)
        await asyncio.wait_for(tunnel.start(cookie, "https" if tls else "http", f"{HOST}:{port}"), 5)
        yield tunnel
        if tunnel.sent_end:
            # Finish reading HTTP/2 DATA before starting the TLS close_notify handshake.
            while not tunnel.ended:
                await asyncio.wait_for(tunnel.pump(), 5)
    finally:
        writer.close()
        await writer.wait_closed()


async def verify_tls(tls):
    try:
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(HOST, TLS_PORT, ssl=tls, server_hostname="wrong.ocip.test"), 5
        )
    except ssl.SSLCertVerificationError:
        pass
    else:
        writer.close()
        await writer.wait_closed()
        raise AssertionError("wrong gateway hostname was accepted")

    http1_only = ssl.create_default_context(cafile=GATEWAY_CA)
    http1_only.set_alpn_protocols(["http/1.1"])
    try:
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(HOST, TLS_PORT, ssl=http1_only), 5
        )
    except (ConnectionError, ssl.SSLError):
        pass
    else:
        writer.close()
        await writer.wait_closed()
        raise AssertionError("TLS listener accepted a client that did not offer h2")


async def run(scenario, use_tls):
    tls = None
    transport = TRANSPORT
    if use_tls:
        tls = ssl.create_default_context(cafile=GATEWAY_CA)
        tls.set_alpn_protocols(["h2", "http/1.1"])
        transport += " over TLS (ALPN h2)"
    connect_gateway = partial(gateway, tls=tls)
    if scenario == "check":
        if tls:
            await verify_tls(tls)
        await check(connect_gateway, transport)
        await verify_large_message(connect_gateway, transport)
        if tls:
            print("Verified Envoy TLS certificate hostname, h2 ALPN selection, and rejection without an h2 offer")
    else:
        await unavailable(connect_gateway, transport)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=("check", "unavailable"))
    parser.add_argument("--tls", action="store_true")
    args = parser.parse_args()
    asyncio.run(run(args.scenario, args.tls))
