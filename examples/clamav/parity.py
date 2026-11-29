"""Compare native c-icap and OCIP against the same live ClamAV daemon."""

from contextlib import ExitStack
from dataclasses import replace
from io import BytesIO
from pathlib import Path
import runpy
import socket
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[2]
icap = runpy.run_path(str(ROOT / "examples/icap/squid-parity.py"))
Case = icap["Case"]
MARKER = b"OCIP-CLAMAV-PARITY-TEST-ONLY"


class Origin(icap["Origin"]):
    def do_POST(self):
        self.server.requests += 1
        index = len(self.server.received)
        self.server.received.append(0)
        length = int(self.headers["Content-Length"])
        body = bytearray()
        while len(body) < length:
            chunk = self.rfile.read1(min(64 * 1024, length - len(body)))
            if not chunk:
                return
            body.extend(chunk)
            self.server.received[index] = len(body)
        self.send_response(201)
        self.send_header("Content-Type", self.headers["Content-Type"])
        self.send_header("Content-Length", str(length))
        self.end_headers()
        self.wfile.write(body)


def cases():
    for large in (False, True):
        for detected in (False, True):
            payload = bytes([0, 255]) * ((640 * 1024) if large else 1024)
            payload += MARKER if detected else b"ordinary-clean-content"
            content_type = "application/octet-stream"
            if large:
                content_type = "multipart/form-data; boundary=ClamAVParity"
                payload = (
                    b"--ClamAVParity\r\nContent-Disposition: form-data; name=file; "
                    b"filename=sample.bin\r\nContent-Type: application/octet-stream\r\n\r\n"
                    + payload + b"\r\n--ClamAVParity--\r\n"
                )
            yield Case(
                "multipart-stream" if large else "raw-file",
                "detected" if detected else "clean",
                "clamav", content_type, payload, MARKER if detected else b"ordinary-clean-content",
                403 if detected else 201, None if detected else payload,
            )
    for detected in (False, True):
        archived = BytesIO()
        with ZipFile(archived, "w") as archive:
            archive.writestr(ZipInfo("sample.bin"), (MARKER if detected else b"ordinary clean data") * 20,
                             compress_type=ZIP_DEFLATED)
        payload = archived.getvalue()
        assert MARKER not in payload
        yield Case(
            "zip", "detected" if detected else "clean", "clamav", "application/zip",
            payload, MARKER, 403 if detected else 201, None if detected else payload,
        )


def wait_for_socket(child, address, command=None):
    family = socket.AF_UNIX if isinstance(address, Path) else socket.AF_INET

    def ready():
        with socket.socket(family) as connection:
            connection.settimeout(0.5)
            connection.connect(str(address) if family == socket.AF_UNIX else address)
            if command is None:
                return True
            connection.sendall(command)
            return connection.recv(64) == b"PONG\0"

    icap["wait_until"](ready, child, timeout=20)


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def native_icap_status(port, case):
    # Read the c-icap verdict directly when Squid stalls after adaptation.
    head = (
        f"POST /echo HTTP/1.1\r\nHost: origin\r\nContent-Type: {case.content_type}\r\n"
        f"Content-Length: {len(case.body)}\r\n\r\n"
    ).encode()
    request = (
        f"REQMOD icap://127.0.0.1:{port}/virus_scan ICAP/1.0\r\n"
        f"Host: 127.0.0.1:{port}\r\nAllow: 204\r\nConnection: close\r\n"
        f"Encapsulated: req-hdr=0, req-body={len(head)}\r\n\r\n"
    ).encode()
    with socket.create_connection(("127.0.0.1", port), timeout=10) as connection:
        connection.sendall(request + head + f"{len(case.body):x}\r\n".encode())
        connection.sendall(case.body)
        connection.sendall(b"\r\n0\r\n\r\n")
        with connection.makefile("rb") as response:
            status = int(response.readline().split()[1])
            assert status == 200, ("native ICAP status", status)
            sections = {}
            for header in iter(response.readline, b"\r\n"):
                assert header, "truncated ICAP status"
                name, value = header.split(b":", 1)
                if name.lower() == b"encapsulated":
                    sections = dict(part.strip().split(b"=", 1) for part in value.split(b","))
            if b"res-hdr" not in sections:
                return None, sections
            http_offset = int(sections[b"res-hdr"])
            assert 0 <= http_offset < 16 * 1024, sections
            assert len(response.read(http_offset)) == http_offset
            line = response.readline().split()
            assert line[0].startswith(b"HTTP/"), (sections, line)
            return int(line[1]), sections


def compare(args, work, origin, native, bridge, case, outage=False):
    for path in ("reqmod", "respmod"):
        counts = []
        origin_bytes = []
        results = []
        large_block = case.label == "multipart-stream-detected"
        for label, port, service in (("c-icap", native, "virus_scan"), ("ocip", bridge, path)):
            hits = origin.requests
            result = icap["through_squid"](
                args, work, origin.server_port, path, port, f"{label}-{path}-{case.label}",
                case, service, read_partial=(label == "c-icap" and case.expected_body is None),
                bounded_wait=8 if label == "c-icap" and large_block else None,
            )
            counts.append(origin.requests - hits)
            origin_bytes.append(sum(origin.received[hits:]))
            results.append(result)
        statuses = tuple(result[0] for result in results)
        legacy_abort = large_block and (statuses[0] is None or 500 <= statuses[0] < 600)
        if outage:
            assert all(400 <= status < 600 for status in statuses), (path, case.label, statuses)
        elif legacy_abort:
            assert statuses[1] == 403, (path, case.label, statuses)
            if path == "reqmod":
                status, sections = native_icap_status(native, case)
                assert status in (None, 403), (status, sections)
                print(f"{path.upper()} {case.label}: direct c-icap HTTP {status}, sections {sections}", flush=True)
        else:
            assert statuses == (case.expected_status,) * 2, (path, case.label, statuses)
        if case.expected_body is None:
            responses = results[1:] if legacy_abort else results
            assert all(
                case.marker not in data and case.body[:64] not in data for _, data in responses
            ), (path, case.label, "payload leak")
            if not outage:
                assert results[1][1] == b"", (path, case.label, "non-empty OCIP block body")
        else:
            assert all(data == case.expected_body for _, data in results), (path, case.label, "changed bytes")
        expected_hits = int(path == "respmod" or case.expected_status == 201)
        assert counts[1] == expected_hits, (path, case.label, counts)
        if legacy_abort:
            if path == "reqmod":
                print(f"{path.upper()} {case.label}: c-icap gateway opened {counts[0]} "
                      f"origin request(s), sent {origin_bytes[0]} original bytes", flush=True)
            else:
                print(f"{path.upper()} {case.label}: c-icap gateway received "
                      f"{len(results[0][1])} HTTP response body bytes before abort", flush=True)
        else:
            assert counts[0] == expected_hits, (path, case.label, counts)
        print(
            f"{path.upper()} {case.label} {len(case.body)} input bytes: "
            f"ICAP HTTP {statuses[0] or 'timeout'}, OCIP HTTP {statuses[1]}, "
            f"{len(case.expected_body or b'')} original bytes delivered by OCIP",
            flush=True,
        )


def main():
    subprocess.run(
        ["dpkg-query", "-W", "clamav-daemon", "c-icap", "libc-icap-mod-virus-scan", "squid"],
        check=True,
    )
    with TemporaryDirectory(prefix="ocip-clamav-") as directory, ExitStack() as services:
        work = Path(directory)
        certs = work / "certs"
        certs.mkdir()
        subprocess.run(["bash", ROOT / "examples/local/generate-certs.sh", certs], check=True)
        database = work / "signatures"
        database.mkdir()
        (database / "pilot.ndb").write_text(f"OCIP.Parity.TestOnly:0:*:{MARKER.hex()}\n")
        scanner_socket = work / "clamd.sock"
        scanner_config = work / "clamd.conf"
        scanner_config.write_text(
            f"DatabaseDirectory {database}\nLocalSocket {scanner_socket}\n"
            "LocalSocketMode 0600\nForeground yes\nLogClean yes\n"
            "StreamMaxLength 16M\nMaxFileSize 16M\nMaxScanSize 32M\nAlertExceedsMax yes\n"
        )
        process = icap["process"]
        scanner_log = work / "clamd.log"
        scanner = services.enter_context(process(["clamd", "--config-file", scanner_config], scanner_log))
        wait_for_socket(scanner, scanner_socket, b"zPING\0")

        modules = next(Path("/usr/lib").glob("*/c_icap/virus_scan.so")).parent
        port = free_port()
        c_icap_config = work / "c-icap.conf"
        c_icap_config.write_text(
            f"Port 127.0.0.1:{port}\nPidFile {work / 'icap.pid'}\n"
            f"CommandsSocket {work / 'icap.ctl'}\n"
            f"ServerLog {work / 'icap-server.log'}\nAccessLog {work / 'icap-access.log'}\n"
            f"TmpDir {work}\nModulesDir {modules}\nServicesDir {modules}\n"
            "LoadMagicFile /etc/c-icap/c-icap.magic\n"
            "Module common clamd_mod.so\nService antivirus_module virus_scan.so\n"
            f"clamd_mod.ClamdSocket {scanner_socket}\n"
            "virus_scan.DefaultEngine clamd\n"
            "virus_scan.ScanFileTypes TEXT DATA EXECUTABLE ARCHIVE GIF JPEG MSOFFICE\n"
            "virus_scan.SendPercentData 0\nvirus_scan.PassOnError off\n"
            "virus_scan.MaxObjectSize 16M\n"
        )
        reference = services.enter_context(process(["c-icap", "-N", "-D", "-f", c_icap_config], work / "c-icap.log"))
        wait_for_socket(reference, ("127.0.0.1", port))

        ocip_log = work / "ocip.log"
        backend = services.enter_context(
            process(["ocip-server", "127.0.0.1:0", certs, "--clamd-socket", scanner_socket], ocip_log)
        )
        server_port = icap["announced_port"](backend, ocip_log, "OCIP listening on ")
        bridge_log = work / "bridge.log"
        bridge = services.enter_context(process([
            "ocip-icap", "127.0.0.1:0", f"https://127.0.0.1:{server_port}", "localhost",
            certs, "clamav", "clamav",
        ], bridge_log))
        bridge_port = icap["announced_port"](bridge, bridge_log, "ICAP bridge listening on ")
        origin = services.enter_context(icap["serve"](icap["ThreadingHTTPServer"](("127.0.0.1", 0), Origin)))
        origin.requests = 0
        origin.received = []
        args = SimpleNamespace(squid="squid", squid_config="icap_io_timeout 10 seconds\n")
        matrix = list(cases())
        for case in matrix:
            compare(args, work, origin, port, bridge_port, case)
        scan_log = scanner_log.read_text()
        expected_detections = 4 * sum(case.verdict == "detected" for case in matrix)
        assert scan_log.count("OCIP.Parity.TestOnly") >= expected_detections, "expected a ClamAV detection for each blocked path"
        print("ClamAV recorded detections from both adapters", flush=True)

        scanner.kill()
        scanner.wait(timeout=10)
        outage = replace(next(cases()), verdict="scanner-unavailable", expected_status=500, expected_body=None)
        compare(args, work, origin, port, bridge_port, outage, outage=True)


if __name__ == "__main__":
    main()
