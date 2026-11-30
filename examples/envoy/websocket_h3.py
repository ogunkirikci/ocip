"""Exercise RFC 9220 WebSocket streams through Envoy over QUIC."""

import argparse
import asyncio
import ssl
from contextlib import asynccontextmanager

from aioquic.asyncio import QuicConnectionProtocol, connect
from aioquic.h3.connection import H3Connection, Setting
from aioquic.h3.events import DataReceived, HeadersReceived
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import ConnectionTerminated, HandshakeCompleted, StreamReset

from websocket import check, unavailable
from websocket_tunnel import ExtendedWebSocket, assert_connected, connect_headers, verify_large_message

HOST = "envoy"
PORT = 18085
TRANSPORT = "HTTP/3 Extended CONNECT"
GATEWAY_CA = "/gateway-ca/ca.pem"


class Tunnel(ExtendedWebSocket):
    def __init__(self, protocol, stream_id):
        super().__init__()
        self.protocol = protocol
        self.stream_id = stream_id
        self.response = None

    async def start(self, cookie):
        while self.protocol.http.received_settings is None:
            await self.pump()
        assert self.protocol.http.received_settings.get(Setting.ENABLE_CONNECT_PROTOCOL) == 1
        headers = connect_headers("https", f"{HOST}:{PORT}", cookie)
        self.protocol.http.send_headers(
            self.stream_id, [(name.encode("ascii"), value.encode("ascii")) for name, value in headers]
        )
        self.protocol.transmit()
        while self.response is None:
            await self.pump()
        assert_connected(self.response)

    async def pump(self):
        await self.protocol.updated.wait()
        self.protocol.updated.clear()
        if self.protocol.termination is not None:
            raise ConnectionError(f"QUIC connection terminated: {self.protocol.termination}")
        if self.ended and self.response is None:
            raise ConnectionError("QUIC stream ended before Extended CONNECT response")

    async def send_data(self, data):
        self.protocol.http.send_data(self.stream_id, data, end_stream=False)
        self.protocol.transmit()

    async def end_stream(self):
        self.protocol.http.send_data(self.stream_id, b"", end_stream=True)
        self.protocol.transmit()


class GatewayProtocol(QuicConnectionProtocol):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.http = H3Connection(self._quic)
        self.updated = asyncio.Event()
        self.alpn = None
        self.termination = None
        self.tunnel = None

    def open_websocket(self):
        self.tunnel = Tunnel(self, self._quic.get_next_available_stream_id())
        return self.tunnel

    def quic_event_received(self, event):
        if isinstance(event, HandshakeCompleted):
            self.alpn = event.alpn_protocol
        elif isinstance(event, ConnectionTerminated):
            self.termination = event
        tunnel = self.tunnel
        if isinstance(event, StreamReset) and tunnel and event.stream_id == tunnel.stream_id:
            tunnel.ended = True
        for http_event in self.http.handle_event(event):
            if tunnel is None or http_event.stream_id != tunnel.stream_id:
                continue
            if isinstance(http_event, HeadersReceived):
                tunnel.response = {name.decode("ascii"): value.decode("ascii") for name, value in http_event.headers}
            elif isinstance(http_event, DataReceived):
                tunnel.receive_data(http_event.data)
            tunnel.ended = http_event.stream_ended
        self.updated.set()


@asynccontextmanager
async def gateway(cookie=None):
    config = QuicConfiguration(
        is_client=True, alpn_protocols=["h3"], cafile=GATEWAY_CA, verify_mode=ssl.CERT_REQUIRED,
        max_stream_data=65536,
    )
    async with asyncio.timeout(15):
        async with connect(HOST, PORT, configuration=config, create_protocol=GatewayProtocol) as protocol:
            assert protocol.alpn == "h3", protocol.alpn
            tunnel = protocol.open_websocket()
            await asyncio.wait_for(tunnel.start(cookie), 5)
            yield tunnel


async def run(scenario):
    if scenario == "check":
        await check(gateway, TRANSPORT)
        await verify_large_message(gateway, TRANSPORT)
        print("Verified QUIC peer certificate, ALPN h3, SETTINGS_ENABLE_CONNECT_PROTOCOL and HTTP 200")
    else:
        await unavailable(gateway, TRANSPORT)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=("check", "unavailable"))
    asyncio.run(run(parser.parse_args().scenario))
