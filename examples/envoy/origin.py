"""Synthetic echo origin for the local Envoy pilot."""

import base64
import json
import socket
from collections import deque
from gzip import compress as gzip_compress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
import brotli


records = deque(maxlen=32)
stream_prefixes = deque(maxlen=32)
record_lock = Lock()
original_reply = "réply".encode()
large_file = b"\x00\xff" * (640 * 1024)
encoders = {"gzip": lambda body: gzip_compress(body, mtime=0), "br": brotli.compress}


class Origin(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        path, _, query = self.path.partition("?")
        if path == "/file-download":
            verdict, _, encoding = query.partition("&")
            body = large_file + ("é".encode() if verdict == "detected" else b"clean")
            self.send_body(body, "application/octet-stream", validators=True, encoding=encoding)
            return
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
                "encoding": self.headers.get("content-encoding"),
            })
        if case == "origin-drop":
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)
            return
        encoding = self.headers.get("content-encoding", "") if self.path == "/inspect" else ""
        self.send_body(original_reply if body else b"", "text/plain", validators=True, encoding=encoding)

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
            if chunk and not body and self.path.startswith(("/multipart-stream", "/file-upload")):
                with record_lock:
                    stream_prefixes.append(self.headers.get("x-pilot-case"))
            if len(chunk) != size or self.rfile.read(2) != b"\r\n":
                raise ValueError("truncated chunk")
            if size == 0:
                return bytes(body)
            body.extend(chunk)

    def send_body(self, body, content_type, validators=False, encoding=""):
        if encoding:
            body = encoders[encoding](body)
        self.send_response(200)
        self.send_header("content-type", content_type)
        self.send_header("content-length", str(len(body)))
        if encoding:
            self.send_header("content-encoding", encoding)
        if validators:
            self.send_header("digest", "sha-256=synthetic")
            self.send_header("etag", '"synthetic"')
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 18081), Origin).serve_forever()
