"""Compare an independent ICAP fixture and the OCIP bridge through a real Squid."""

import argparse
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from http.client import HTTPConnection, IncompleteRead
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import socket
from socketserver import StreamRequestHandler, ThreadingTCPServer
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
from typing import Optional
import time


ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Case:
    profile: str
    verdict: str
    policy: str
    content_type: str
    body: bytes
    marker: bytes
    expected_status: int
    expected_body: Optional[bytes]
    encoding: str = "identity"

    @property
    def label(self):
        return f"{self.profile}-{self.verdict}"


def cases():
    text = "aéb".encode()
    escaped = br"a\u00e9b"
    json_body = b'{"pad":"' + b"j" * 16384 + b'","message":"' + escaped + b'"}'
    file_marker = "\u0000OCIP-PRIVATE-é".encode() + b"\xff"
    file_body = b"\xff" * 16384 + file_marker
    profiles = (
        ("text", "text/plain", text, text, b"aXb"),
        ("text-preview", "text/plain", b"x" * 16384 + text, text, b"x" * 16384 + b"aXb"),
        ("json", "application/problem+json", json_body, escaped, json_body.replace(escaped, b"aXb")),
        ("file", "application/octet-stream", file_body, file_marker, None),
    )
    for profile, content_type, body, marker, modified in profiles:
        if profile == "text-preview":
            yield Case(profile, "modify", "test-mask", content_type, body, marker, 201, modified)
            continue
        yield Case(profile, "allow", "test-allow", content_type, body, marker, 201, body)
        if modified is not None:
            yield Case(profile, "modify", "test-mask", content_type, body, marker, 201, modified)
        else:
            yield Case(profile, "modify-unsupported", "test-mask", content_type, body, marker, 500, None)
            yield Case(profile, "block-on-match", "test-block-on-match", content_type, body, marker, 403, b"")
        yield Case(profile, "block", "test-block", content_type, body, marker, 403, b"")
        yield Case(profile, "error", "unknown-policy", content_type, body, marker, 500, None)


    boundary = b"OCIP-Upload"
    content_type = 'multipart/form-data; boundary="OCIP-Upload"'
    title = "aéb".encode()
    file_data = b"\x00\xff" * 8192 + file_marker

    def multipart(value, data=file_data):
        return b"".join((
            b"--" + boundary + b'\r\nContent-Disposition: form-data; name="title"\r\n\r\n',
            value,
            b"\r\n--" + boundary + b'\r\nContent-Disposition: form-data; name="files"; filename="a.bin"\r\n',
            b"Content-Type: application/octet-stream\r\n\r\n",
            data,
            b"\r\n--" + boundary + b'\r\nContent-Disposition: form-data; name="files"; filename="empty.bin"\r\n\r\n',
            b"\r\n--" + boundary + b"--\r\n",
        ))

    form = multipart(title)
    yield Case("multipart", "allow", "test-allow", content_type, form, file_marker, 201, form)
    yield Case("multipart", "modify", "test-mask", content_type, form, title, 201, multipart(b"aXb"))
    yield Case("multipart", "block", "test-block", content_type, form, file_marker, 403, b"")
    yield Case("multipart", "block-on-match", "test-block-on-match", content_type, multipart(b"clean"),
               file_marker, 403, b"")
    yield Case("multipart", "error", "unknown-policy", content_type, form, file_marker, 500, None)
    truncated = form[:-(len(boundary) + 6)]
    yield Case("multipart", "invalid", "test-allow", content_type, truncated, file_marker, 500, None)
    large_file = bytes([0, 255]) * (640 * 1024) + file_marker
    large_form = multipart(title, large_file)
    label = "multipart-stream"
    yield Case(label, "allow", "test-allow", content_type, large_form, file_marker, 201, large_form)
    yield Case(label, "modify", "test-mask", content_type, large_form, title, 201, multipart(b"aXb", large_file))
    yield Case(label, "block", "test-block", content_type, large_form, file_marker, 403, b"")
    yield Case(label, "block-on-match", "test-block-on-match", content_type, multipart(b"clean", large_file),
               file_marker, 403, b"")
    yield Case(label, "error", "unknown-policy", content_type, large_form, file_marker, 500, None)
    yield Case(label, "invalid", "test-allow", content_type, large_form[:-(len(boundary) + 6)],
               file_marker, 500, None)


class Origin(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        self.server.requests += 1
        body = self.rfile.read(int(self.headers["Content-Length"]))
        self.send_response(201)
        self.send_header("Content-Type", self.headers["Content-Type"])
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def handle(self):
        try:
            super().handle()
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *_):
        pass


class Reference(StreamRequestHandler):
    """Scripted RFC 3507 responses with no dependency on the OCIP protocol or SDK."""

    def handle(self):
        method = self.rfile.readline().split()[0]
        fields = {}
        while (line := self.rfile.readline()) != b"\r\n":
            name, value = line.split(b":", 1)
            fields[name.lower()] = value.strip()

        extra = f"Methods: {self.server.method}\r\nAllow: 204\r\nOptions-TTL: 60\r\n"
        if method == b"OPTIONS":
            self.reply("200 OK", "null-body=0", extra=extra)
            return

        assert method.decode() == self.server.method
        parts = dict(part.strip().split(b"=") for part in fields[b"encapsulated"].split(b","))
        raw = self.rfile.read(max(map(int, parts.values())))
        prefix = "req" if method == b"REQMOD" else "res"
        head = raw[int(parts[f"{prefix}-hdr".encode()]):]
        body = bytearray()
        while size := int(self.rfile.readline().strip(), 16):
            body.extend(self.rfile.read(size))
            assert self.rfile.read(2) == b"\r\n"
        assert self.rfile.read(2) == b"\r\n"
        case = self.server.case
        assert body == case.body

        verdict = case.verdict
        if verdict == "allow" and b"204" in fields.get(b"allow", b"").split(b","):
            self.reply("204 No Content", "null-body=0")
        elif verdict == "allow":
            self.reply("200 OK", f"{prefix}-hdr=0, {prefix}-body={len(head)}", head, body)
        elif verdict == "modify":
            replacement = body.replace(case.marker, b"aXb")
            assert replacement == case.expected_body
            old_length = f"Content-Length: {len(body)}\r\n".encode()
            new_length = f"Content-Length: {len(replacement)}\r\n".encode()
            assert old_length in head
            head = head.replace(old_length, new_length)
            self.reply("200 OK", f"{prefix}-hdr=0, {prefix}-body={len(head)}", head, replacement)
        elif verdict in ("block", "block-on-match"):
            if verdict == "block-on-match":
                assert "é".encode() in body
            head = b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"
            self.reply("200 OK", f"res-hdr=0, null-body={len(head)}", head)
        elif verdict == "invalid":
            self.reply("415 Unsupported Media Type", "null-body=0")
        else:
            assert verdict in ("error", "modify-unsupported")
            self.reply("502 Bad Gateway", "null-body=0")

    def reply(self, status, parts, head=b"", body=None, extra=""):
        self.wfile.write(
            f'ICAP/1.0 {status}\r\nISTag: "Reference1"\r\nConnection: close\r\n'
            f"{extra}Encapsulated: {parts}\r\n\r\n".encode()
        )
        self.wfile.write(head)
        if body is not None:
            self.wfile.write(f"{len(body):x}\r\n".encode() + body + b"\r\n0\r\n\r\n")


@contextmanager
def serve(server):
    server.daemon_threads = True
    with server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def process(command, log):
    with log.open("w+") as output, subprocess.Popen(
        command, stdout=output, stderr=subprocess.STDOUT
    ) as child:
        try:
            yield child
        except Exception as error:
            output.seek(0)
            raise RuntimeError(f"{log.name}\n{output.read()}") from error
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    child.kill()


def wait_until(probe, child, timeout=10):
    until = time.monotonic() + timeout
    while child.poll() is None and time.monotonic() < until:
        try:
            if result := probe():
                return result
        except OSError:
            pass
        time.sleep(0.05)
    raise RuntimeError("listener did not start")


def announced_port(child, log, line_prefix):
    def port():
        for line in log.read_text().splitlines():
            if line.startswith(line_prefix):
                return int(line.rsplit(":", 1)[1])
        return None

    return wait_until(port, child)


def through_squid(args, work, origin, path, icap_port, label, case, service=None, *, read_partial=False, bounded_wait=None):
    with socket.socket() as port_reservation:
        port_reservation.bind(("127.0.0.1", 0))
        port = port_reservation.getsockname()[1]
    vector = "reqmod_precache" if path == "reqmod" else "respmod_precache"
    config = work / f"{label}.conf"
    config.write_text(
        f"http_port 127.0.0.1:{port}\n"
        "http_access allow localhost\nhttp_access deny all\n"
        "visible_hostname ocip-parity.local\npid_filename none\n"
        "cache deny all\naccess_log none\nshutdown_lifetime 0 seconds\n"
        f"cache_log {work / (label + '.cache.log')}\n"
        "icap_enable on\nicap_preview_enable on\n"
        f"icap_service inspection {vector} icap://127.0.0.1:{icap_port}/{service or path} bypass=off\n"
        "adaptation_access inspection allow all\n"
        + args.squid_config
    )

    def ready():
        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
            return True

    with process([args.squid, "-N", "-d", "1", "-f", config], work / f"{label}.log") as child:
        wait_until(ready, child)
        connection = HTTPConnection("127.0.0.1", port, timeout=bounded_wait or 45)
        try:
            headers = {"Content-Type": case.content_type}
            if case.encoding != "identity":
                headers["Content-Encoding"] = case.encoding
            connection.request(
                "POST", f"http://127.0.0.1:{origin}/echo",
                case.body, headers,
            )
            try:
                response = connection.getresponse()
            except TimeoutError:
                if bounded_wait is None:
                    raise
                return None, b""
            received = bytearray()
            try:
                if bounded_wait is None:
                    return response.status, response.read()
                while data := response.read1(16 * 1024):
                    received.extend(data)
                if response.length not in (None, 0):
                    return None, bytes(received)
                return response.status, bytes(received)
            except IncompleteRead as error:
                if not read_partial:
                    raise
                print(f"{label}: incomplete HTTP {response.status} response ({len(error.partial)} bytes)", flush=True)
                received.extend(error.partial)
                return response.status if response.status >= 400 else None, bytes(received)
            except TimeoutError:
                if bounded_wait is None:
                    raise
                return None, bytes(received)
        finally:
            connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--squid", default="squid")
    parser.add_argument("--profile", help="Run only the selected body profile")
    parser.add_argument("--target", type=Path, default=ROOT / "target" / "debug")
    parser.add_argument("--squid-config", type=Path, help="Extra Squid directives for local paths")
    args = parser.parse_args()
    selected = [case for case in cases() if not args.profile or case.profile == args.profile]
    if not selected:
        parser.error(f"unknown profile: {args.profile}")
    args.squid_config = args.squid_config.read_text() + "\n" if args.squid_config else ""
    with TemporaryDirectory(prefix="ocip-squid-parity-") as temp, ExitStack() as stack:
        work = Path(temp)
        certs = work / "certs"
        certs.mkdir()
        subprocess.run(["bash", ROOT / "examples/local/generate-certs.sh", certs], check=True)
        backend_log = work / "server.log"
        backend = stack.enter_context(
            process([args.target / "ocip-server", "127.0.0.1:0", certs], backend_log)
        )
        backend_port = announced_port(backend, backend_log, "OCIP listening on ")
        origin = stack.enter_context(serve(ThreadingHTTPServer(("127.0.0.1", 0), Origin)))
        origin.requests = 0
        for case in selected:
            bridge_log = work / f"bridge-{case.label}.log"
            command = [
                args.target / "ocip-icap", "127.0.0.1:0", f"https://127.0.0.1:{backend_port}",
                "localhost", certs, case.policy, case.policy,
            ]
            with process(command, bridge_log) as bridge:
                bridge_port = announced_port(bridge, bridge_log, "ICAP bridge listening on ")
                for path in ("reqmod", "respmod"):
                    hits = origin.requests
                    expected_hits = int(path == "respmod" or case.expected_status == 201)
                    with serve(ThreadingTCPServer(("127.0.0.1", 0), Reference)) as reference:
                        reference.case = case
                        reference.method = path.upper()
                        icap = through_squid(
                            args, work, origin.server_port, path, reference.server_address[1],
                            f"reference-{path}-{case.label}", case,
                        )
                    assert origin.requests == hits + expected_hits, (path, case.label, "reference")
                    candidate = through_squid(
                        args, work, origin.server_port, path, bridge_port,
                        f"bridge-{path}-{case.label}", case,
                    )
                    assert origin.requests == hits + 2 * expected_hits, (path, case.label, "bridge")
                    assert icap[0] == candidate[0] == case.expected_status, (
                        path, case.label, icap[0], candidate[0]
                    )
                    if case.expected_body is None:
                        assert case.marker not in icap[1] and case.marker not in candidate[1], (
                            path, case.label, "protected body entered the gateway error"
                        )
                    else:
                        assert icap[1] == candidate[1] == case.expected_body, (path, case.label)
                    print(f"{path.upper()} {case.label} ({len(case.body)} input bytes): "
                          f"HTTP {candidate[0]} · "
                          f"{len(case.expected_body or b'')} inspected body bytes delivered", flush=True)



if __name__ == "__main__":
    main()
