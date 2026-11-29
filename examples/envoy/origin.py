"""Synthetic echo origin for the local Envoy pilot."""

import base64
import json
import socket
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock


records = deque(maxlen=32)
stream_prefixes = deque(maxlen=32)
record_lock = Lock()
original_reply = "réply".encode()


class Origin(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        if not self.path.startswith("/seen/"):
            self.send_error(404)
            return
        case = self.path.removeprefix("/seen/")
        with record_lock:
            record = next((item for item in reversed(records) if item["case"] == case), None)
            if record is None and case in stream_prefixes:
                record = {"case": case, "partial": True}
        payload = json.dumps(record).encode()
        self.send_body(payload, "application/json")

    def do_POST(self):
        try:
            body = self.read_post_body()
        except (ValueError, OSError):
            self.close_connection = True
            return
        length = len(body)
        case = self.headers.get("x-pilot-case")
        if len(body) != length or case is None:
            self.close_connection = True
            return
        with record_lock:
            records.append({
                "case": case,
                "length": length,
                "body": base64.b64encode(body).decode(),
                "digest": self.headers.get("digest"),
            })
        if case == "origin-drop":
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            return
        self.send_body(original_reply if body else b"", "text/plain", validators=True)

    def read_post_body(self):
        limit = 16 * 1024 * 1024
        if self.headers.get("transfer-encoding", "").lower() != "chunked":
            length = int(self.headers.get("content-length", "0"))
            if not 0 <= length <= limit:
                raise ValueError("body size")
            body = self.rfile.read(length)
            if len(body) != length:
                raise ValueError("truncated body")
            return body

        body = bytearray()
        while True:
            size = int(self.rfile.readline(100).strip(), 16)
            if size < 0 or size > limit - len(body):
                raise ValueError("chunk size")
            chunk = self.rfile.read(size)
            if chunk and not body and self.path.startswith("/multipart-stream"):
                with record_lock:
                    stream_prefixes.append(self.headers.get("x-pilot-case"))
            if len(chunk) != size or self.rfile.read(2) != b"\r\n":
                raise ValueError("truncated chunk")
            if size == 0:
                return bytes(body)
            body.extend(chunk)

    def send_body(self, body, content_type, validators=False):
        self.send_response(200)
        self.send_header("content-type", content_type)
        self.send_header("content-length", str(len(body)))
        if validators:
            self.send_header("digest", "sha-256=synthetic")
            self.send_header("etag", '"synthetic"')
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 18081), Origin).serve_forever()
