"""Measure concurrent clean uploads and downloads through the ClamAV parity stacks."""

import argparse
from collections import Counter
from contextlib import ExitStack
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
from random import Random
import re
import socket
import sys
from string import Template
from threading import Barrier, Event, Thread
from time import monotonic

from parity import MARKER, free_port, icap, print_versions, scanner_stack


MIB = 1024 * 1024
SIZES = (256 * 1024, 2 * MIB)
DIRECTIONS = ("upload", "download")
TICKS_PER_SECOND = os.sysconf("SC_CLK_TCK")


class Origin(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        body = self.server.bodies[int(self.path.rsplit("/", 1)[1])]
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        digest = sha256()
        try:
            if self.headers.get("Transfer-Encoding") == "chunked":
                total = 0
                while size := int(self.rfile.readline(128).strip(), 16):
                    total += size
                    if size < 0 or total > 16 * MIB:
                        raise ValueError("invalid upload length")
                    self.hash_bytes(digest, size)
                    if self.rfile.read(2) != b"\r\n":
                        raise ValueError("invalid chunk separator")
                if self.rfile.read(2) != b"\r\n":
                    raise ValueError("unsupported trailers")
            else:
                self.hash_bytes(digest, int(self.headers["Content-Length"]))
        except (ValueError, KeyError, TypeError, EOFError):
            self.close_connection = True
            return
        self.send_response(204)
        self.send_header("X-Body-SHA256", digest.hexdigest())
        self.end_headers()

    def hash_bytes(self, digest, remaining):
        if not 0 <= remaining <= 16 * MIB:
            raise ValueError("invalid upload length")
        while remaining:
            data = self.rfile.read(min(remaining, 64 * 1024))
            if not data:
                raise EOFError("incomplete upload")
            remaining -= len(data)
            digest.update(data)

    def log_message(self, *_):
        pass


class OriginServer(ThreadingHTTPServer):
    def handle_error(self, request, client_address):
        # A fail-closed proxy may reset its origin connection mid-download.
        if not isinstance(sys.exception(), (BrokenPipeError, ConnectionResetError)):
            super().handle_error(request, client_address)


def proxy_config(work, label, port, icap_port, services, keep_service_active):
    upload, download = services
    config = work / f"{label}.conf"
    config.write_text(
        f"http_port 127.0.0.1:{port}\n"
        "http_access allow localhost\nhttp_access deny all\n"
        "visible_hostname ocip-benchmark.local\npid_filename none\n"
        "cache deny all\naccess_log none\nshutdown_lifetime 0 seconds\n"
        f"cache_log {work / (label + '.cache.log')}\n"
        "icap_enable on\nicap_preview_enable on\nicap_io_timeout 10 seconds\n"
        "acl uploads method POST\nacl downloads method GET\n"
        f"icap_service file_upload reqmod_precache icap://127.0.0.1:{icap_port}/{upload} bypass=off\n"
        f"icap_service file_download respmod_precache icap://127.0.0.1:{icap_port}/{download} bypass=off\n"
        "adaptation_access file_upload allow uploads\nadaptation_access file_upload deny all\n"
        "adaptation_access file_download allow downloads\nadaptation_access file_download deny all\n"
        + ("icap_service_failure_limit -1\n" if keep_service_active else "")
    )
    return config


def envoy_config(work, label, port, origin_port, adapter_endpoint):
    if isinstance(adapter_endpoint, Path):
        address = {"pipe": {"path": str(adapter_endpoint)}}
    else:
        address = {"socket_address": {"address": "127.0.0.1", "port_value": adapter_endpoint}}
    template = Template(Path(__file__).with_name("envoy-benchmark.yaml").read_text())
    config = work / f"{label}.yaml"
    config.write_text(template.substitute(listener_port=port, origin_port=origin_port,
                                          adapter_address=json.dumps(address)))
    return config


def transaction(connection, url, direction, body, digest):
    started = monotonic()
    try:
        if direction == "upload":
            connection.request("POST", f"{url}/upload", body,
                               {"Content-Type": "application/octet-stream"})
        else:
            connection.request("GET", f"{url}/download/{len(body)}")
        response = connection.getresponse()
        received = response.read()
        if direction == "upload":
            valid = response.status == 204 and response.getheader("X-Body-SHA256") == digest
        else:
            valid = response.status == 200 and len(received) == len(body) and sha256(received).hexdigest() == digest
        status = "ok" if valid else "integrity" if response.status in (200, 204) else str(response.status)
    except (OSError, HTTPException) as error:
        connection.close()
        status = type(error).__name__
    return status, (monotonic() - started) * 1000


def process_snapshot():
    result = {}
    for path in Path("/proc").glob("[0-9]*/stat"):
        try:
            fields = path.read_text().rsplit(")", 1)[1].split()
            result[int(path.parent.name)] = (int(fields[1]), int(fields[11]) + int(fields[12]))
        except FileNotFoundError:
            pass
    return result


def descendants(snapshot, roots):
    family = set(roots)
    while True:
        children = {pid for pid, (parent, _) in snapshot.items() if parent in family}
        if children <= family:
            return family
        family |= children


def rss_mib(pid):
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024
    except FileNotFoundError:
        pass
    return 0


class Resources:
    def __init__(self, groups):
        self.groups = groups
        self.last = {}
        self.ticks = Counter()
        self.peak = Counter()
        self.shmem_peak = None
        self.stop = Event()
        self.sample(count_cpu=False)
        self.thread = Thread(target=self.monitor, daemon=True)

    def sample(self, count_cpu=True):
        snapshot = process_snapshot()
        total_rss = 0
        adaptation_rss = 0
        for group, roots in self.groups.items():
            active = descendants(snapshot, roots) & snapshot.keys()
            rss = 0
            for pid in active:
                ticks = snapshot[pid][1]
                if count_cpu:
                    self.ticks[group] += max(0, ticks - self.last.get(pid, 0))
                self.last[pid] = ticks
                rss += rss_mib(pid)
            self.peak[group] = max(self.peak[group], rss)
            if group in ("envoy_adapter", "ocip_server"):
                adaptation_rss += rss
            total_rss += rss
        if "envoy_adapter" in self.groups:
            self.peak["adaptation"] = max(self.peak["adaptation"], adaptation_rss)
        self.peak["total"] = max(self.peak["total"], total_rss)
        try:
            for line in Path("/sys/fs/cgroup/memory.stat").read_text().splitlines():
                if line.startswith("shmem "):
                    shmem = int(line.split()[1]) / MIB
                    self.shmem_peak = max(self.shmem_peak or 0, shmem)
                    break
        except OSError:
            pass

    def monitor(self):
        while not self.stop.wait(0.1):
            self.sample()

    def result(self, elapsed):
        self.stop.set()
        self.thread.join()
        self.sample()
        cpu = {group: 100 * self.ticks[group] / (TICKS_PER_SECOND * elapsed) for group in self.groups}
        cpu["total"] = sum(cpu.values())
        if "envoy_adapter" in cpu:
            cpu["adaptation"] = cpu["envoy_adapter"] + cpu["ocip_server"]
        return {"cpu_pct_one_core": cpu, "peak_rss_mib": dict(self.peak),
                "peak_cgroup_shmem_mib": self.shmem_peak}


def measure(port, url, body, concurrency, seconds, groups, scanner_log):
    ready = Barrier(concurrency + 1, timeout=45)
    run = Event()
    digest = sha256(body).hexdigest()
    deadline = 0

    def worker(index):
        direction = DIRECTIONS[index % 2]
        connection = HTTPConnection("127.0.0.1", port, timeout=12)
        try:
            transaction(connection, url, direction, body, digest)
            ready.wait()
            run.wait()
            outcomes = Counter()
            latencies = []
            while monotonic() < deadline:
                status, latency = transaction(connection, url, direction, body, digest)
                outcomes[status] += 1
                if status == "ok":
                    latencies.append(latency)
            return direction, outcomes, latencies
        finally:
            connection.close()

    with ThreadPoolExecutor(max_workers=concurrency) as workers:
        jobs = [workers.submit(worker, index) for index in range(concurrency)]
        ready.wait()
        clean_before = scanner_log.read_text().count(": OK")
        resources = Resources(groups)
        resources.thread.start()
        started = monotonic()
        deadline = started + seconds
        run.set()
        results = [job.result() for job in jobs]
        elapsed = monotonic() - started
    measurement = {"seconds": elapsed, **resources.result(elapsed), "directions": {}}
    for direction in DIRECTIONS:
        outcomes = Counter()
        latencies = []
        for name, statuses, times in results:
            if name == direction:
                outcomes.update(statuses)
                latencies.extend(times)
        if outcomes["integrity"]:
            raise AssertionError(f"{direction}: a success status returned incorrect bytes")
        measurement["directions"][direction] = {"counts": dict(outcomes), "success_ms": latencies}
    copies = sum(len(data["success_ms"]) for data in measurement["directions"].values())
    measurement["clean_scans"] = scanner_log.read_text().count(": OK") - clean_before
    if measurement["clean_scans"] < copies:
        raise AssertionError(f"only {measurement['clean_scans']} ClamAV scans for {copies} verified copies")
    return measurement


def canary(port, url, scanner_log):
    before = scanner_log.read_text().count("OCIP.Parity.TestOnly")
    connection = HTTPConnection("127.0.0.1", port, timeout=10)
    body = MARKER * 12
    try:
        for method, path, data in (("POST", "upload", body), ("GET", f"download/{len(body)}", None)):
            headers = {"Content-Type": "application/octet-stream"} if data is not None else {}
            connection.request(method, f"{url}/{path}", data, headers)
            response = connection.getresponse()
            if response.status != 403 or body in response.read():
                raise AssertionError(f"{method} policy canary failed with HTTP {response.status}")
    finally:
        connection.close()
    if scanner_log.read_text().count("OCIP.Parity.TestOnly") - before != 2:
        raise AssertionError("expected one ClamAV detection for each policy canary")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=4)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[2, 8, 16])
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--envoy", action="store_true", help="Use Envoy with ext_proc on the OCIP lane")
    parser.add_argument("--envoy-adapter-unix", action="store_true",
                        help="Use a local Unix socket for Envoy ext_proc")
    parser.add_argument("--clamd-file-descriptor", action="store_true",
                        help="Pass retained raw files to local ClamAV by descriptor")
    parser.add_argument("--size-kib", type=int, nargs="+", default=[size // 1024 for size in SIZES])
    parser.add_argument("--keep-service-active", action="store_true",
                        help="Disable Squid's ICAP suspension threshold for overload diagnosis")
    args = parser.parse_args()
    if not math.isfinite(args.seconds) or args.seconds <= 0 or args.repeats < 1:
        parser.error("seconds and repeats must be positive")
    if any(value < 2 or value > 64 or value % 2 for value in args.concurrency):
        parser.error("concurrency must be even and between 2 and 64")
    if any(value < 1 or value > 16 * 1024 for value in args.size_kib):
        parser.error("file sizes must be between 1 KiB and 16 MiB")

    if (args.clamd_file_descriptor or args.envoy_adapter_unix) and not args.envoy:
        parser.error("Envoy adapter socket and ClamAV descriptor options require --envoy")

    random = Random(20261129)
    sizes = [size * 1024 for size in args.size_kib]
    matrix = []
    print_versions()
    with scanner_stack(disable_cache=True, enable_bridge=not args.envoy,
                       file_descriptor=args.clamd_file_descriptor) as stack, ExitStack() as services:
        server = OriginServer(("127.0.0.1", 0), Origin)
        server.bodies = {size: random.randbytes(size) for size in sizes}
        server.bodies[len(MARKER) * 12] = MARKER * 12
        url = f"http://127.0.0.1:{server.server_port}"
        if args.envoy:
            adapter_log = stack.work / "envoy-adapter.log"
            adapter_socket = stack.work / "ext-proc.sock"
            listen = f"unix:{adapter_socket}" if args.envoy_adapter_unix else "127.0.0.1:0"
            adapter = services.enter_context(icap["process"]([
                "ocip-envoy", "--file-streaming", listen,
                f"https://127.0.0.1:{stack.backend_port}", "localhost",
                stack.certs, "clamav", "clamav",
            ], adapter_log))
            if args.envoy_adapter_unix:
                def ready_adapter():
                    with socket.socket(socket.AF_UNIX) as connection:
                        connection.connect(str(adapter_socket))
                    return True

                icap["wait_until"](ready_adapter, adapter)
                adapter_endpoint = adapter_socket
            else:
                adapter_endpoint = icap["announced_port"](adapter, adapter_log, "Envoy adapter listening on ")
        else:
            adapter, adapter_log = stack.bridge, stack.bridge_log
        with icap["serve"](server):
            for size in sizes:
                for concurrency in args.concurrency:
                    for repeat in range(args.repeats):
                        order = ("ICAP", "OCIP") if repeat % 2 == 0 else ("OCIP", "ICAP")
                        for route in order:
                            label = f"{size}-{concurrency}-{repeat}-{route}"
                            port = free_port()
                            direct = route == "OCIP" and args.envoy
                            if direct:
                                config = envoy_config(stack.work, label, port, server.server_port, adapter_endpoint)
                                command = ["envoy", "-c", config, "--concurrency", "1", "--log-level", "warning"]
                                gateway_url = ""
                            else:
                                icap_port, service_paths = (
                                    (stack.reference_port, ("virus_scan", "virus_scan")) if route == "ICAP"
                                    else (stack.bridge_port, ("reqmod", "respmod"))
                                )
                                config = proxy_config(stack.work, label, port, icap_port, service_paths,
                                                      args.keep_service_active)
                                command = ["squid", "-N", "-f", config]
                                gateway_url = url
                            adaptation = ({stack.reference.pid} if route == "ICAP"
                                          else {adapter.pid, stack.backend.pid})
                            with icap["process"](command, stack.work / f"{label}.log") as gateway:
                                def ready():
                                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                                        return True

                                icap["wait_until"](ready, gateway)
                                canary(port, gateway_url, stack.scanner_log)
                                groups = {"gateway": {gateway.pid}, "adaptation": adaptation,
                                          "clamav": {stack.scanner.pid}}
                                if direct:
                                    groups.pop("adaptation")
                                    groups.update(envoy_adapter={adapter.pid}, ocip_server={stack.backend.pid})
                                log_offset = adapter_log.stat().st_size
                                backend_offset = stack.backend_log.stat().st_size
                                result = measure(port, gateway_url, server.bodies[size], concurrency,
                                                 args.seconds, groups, stack.scanner_log)
                                if route == "OCIP":
                                    with adapter_log.open() as log:
                                        log.seek(log_offset)
                                        bridge_log = log.read()
                                        result["ocip_rpc_failures"] = dict(Counter(
                                            f"{code}/{reason}" for code, reason in re.findall(
                                                r"code: (\w+), reason: Some\((\w+)\)", bridge_log
                                            )
                                        ))
                                    if os.environ.get("OCIP_PROFILE"):
                                        with stack.backend_log.open() as log:
                                            log.seek(backend_offset)
                                            backend_log = log.read()
                                        result["profiles"] = [
                                            {"phase": line.split()[1], **dict(re.findall(r"(\w+)=(\w+)", line))}
                                            for line in (bridge_log + "\n" + backend_log).splitlines()
                                            if line.startswith("OCIP_PROFILE ")
                                        ]
                            if not direct:
                                gateway_log = stack.work / f"{label}.cache.log"
                                result["gateway_suspensions"] = gateway_log.read_text().count(
                                    "suspending ICAP service for too many failures"
                                )
                            topology = "Envoy + ocip-envoy" if direct else (
                                "Squid + c-icap" if route == "ICAP" else "Squid + ocip-icap"
                            )
                            matrix.append({"path": route, "bytes": size, "concurrency": concurrency,
                                           "repeat": repeat + 1, "topology": topology, **result})
                            counts = [result["directions"][d]["counts"] for d in DIRECTIONS]
                            print(f"{label} {result['seconds']:.2f}s {counts}", flush=True)
    options = {**vars(args), "tokio_worker_threads": os.environ.get("TOKIO_WORKER_THREADS"),
               "ocip_current_thread": os.environ.get("OCIP_CURRENT_THREAD") == "1"}
    print("BENCHMARK_JSON " + json.dumps({"options": options, "runs": matrix}, separators=(",", ":")))


if __name__ == "__main__":
    main()
