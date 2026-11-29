"""HTTP assertions for the synthetic buffered pilot."""

import argparse
import base64
import http.client
import json
import socket
import time


ORIGINAL = "aéb".encode()
REPLY = "réply".encode()


def post(host, path, case, data=ORIGINAL, content_type="text/plain"):
    conn = http.client.HTTPConnection(host, 18080, timeout=45)
    try:
        conn.request("POST", path, data, {
            "content-type": content_type,
            "digest": "sha-256=synthetic",
            "x-pilot-case": case,
        })
        result = conn.getresponse()
        headers = {key.lower(): value for key, value in result.getheaders()}
        payload = bytearray()
        try:
            while data := result.read1(8192):
                payload.extend(data)
        except http.client.IncompleteRead as error:
            payload.extend(error.partial)
            return None, headers, bytes(payload)
        except ConnectionResetError:
            return None, headers, bytes(payload)
        status = result.status if result.length in (None, 0) else None
        return status, headers, bytes(payload)
    except (http.client.RemoteDisconnected, ConnectionResetError):
        return None, {}, b""
    finally:
        conn.close()


def seen(host, case):
    conn = http.client.HTTPConnection(host, 18081, timeout=2)
    try:
        conn.request("GET", f"/seen/{case}")
        return json.load(conn.getresponse())
    finally:
        conn.close()


def assert_origin(host, case, body, digest):
    record = seen(host, case)
    assert record is not None, f"origin did not receive {case}"
    assert base64.b64decode(record["body"]) == body, record
    assert record["length"] == len(body), record
    assert record["digest"] == digest, record


def wait_for_envoy(host):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, 18080), timeout=0.5):
                return
        except OSError:
            time.sleep(0.1)
    raise AssertionError("Envoy listener did not start")


def decisions(envoy, origin):
    status, headers, payload = post(envoy, "/allow", "allow")
    assert (status, payload) == (200, REPLY), (status, headers, payload)
    assert headers["content-length"] == str(len(REPLY)), headers
    assert headers["etag"] == '"synthetic"', headers
    assert_origin(origin, "allow", ORIGINAL, "sha-256=synthetic")

    status, headers, payload = post(envoy, "/inspect", "modify")
    assert (status, payload) == (200, b"rXply"), (status, headers, payload)
    assert headers["content-length"] == "5", headers
    assert "etag" not in headers and "digest" not in headers, headers
    assert_origin(origin, "modify", b"aXb", None)

    status, _, payload = post(envoy, "/request-block", "request-block")
    assert status == 403 and not payload, (status, payload)
    assert seen(origin, "request-block") is None

    status, _, payload = post(envoy, "/response-block", "response-block")
    assert status in (403, None) and not payload, (status, payload)
    assert_origin(origin, "response-block", ORIGINAL, "sha-256=synthetic")
    print(f"Verified response block with zero payload bytes ({status or 'reset'})")

    status, headers, payload = post(envoy, "/allow", "empty", b"")
    assert (status, payload) == (200, b""), (status, headers, payload)
    assert_origin(origin, "empty", b"", "sha-256=synthetic")

    status, _, payload = post(envoy, "/allow", "limit", b"x" * (1024 * 1024 + 1))
    assert status == 413 and b"xxxx" not in payload, (status, payload[:30])
    assert seen(origin, "limit") is None

    status, _, payload = post(envoy, "/allow", "origin-drop")
    assert status in (502, 503, None) and REPLY not in payload, (status, payload)
    assert_origin(origin, "origin-drop", ORIGINAL, "sha-256=synthetic")

    with socket.create_connection((envoy, 18080), timeout=2) as conn:
        conn.sendall(
            b"POST /allow HTTP/1.1\r\nHost: pilot\r\n"
            b"Content-Type: text/plain\r\nContent-Length: 4\r\n"
            b"X-Pilot-Case: client-drop\r\n\r\nx"
        )
    assert seen(origin, "client-drop") is None
    status, _, payload = post(envoy, "/allow", "after-drop")
    assert (status, payload) == (200, REPLY), (status, payload)
    print("Verified allow, modify, block, empty body, size limit and both disconnect paths")


def streaming_upload(envoy, origin):
    media = "multipart/form-data; boundary=OCIP-Upload"
    binary = b"\x00\xff" * (640 * 1024) + "late-é".encode()

    def form(title):
        return b"".join((
            b"--OCIP-Upload\r\nContent-Disposition: form-data; name=title\r\n\r\n",
            title,
            b"\r\n--OCIP-Upload\r\nContent-Disposition: form-data; name=file; filename=test.bin\r\n\r\n",
            binary,
            b"\r\n--OCIP-Upload--\r\n",
        ))

    status, _, payload = post(envoy, "/multipart-stream", "large-modify", form(ORIGINAL), media)
    assert (status, payload) == (200, REPLY), (status, payload[:100])
    assert_origin(origin, "large-modify", form(b"aXb"), None)

    status, _, payload = post(envoy, "/multipart-stream-block", "large-block", form(b"clean"), media)
    assert (status, payload) == (403, b""), (status, payload[:100])
    assert seen(origin, "large-block") is None

    status, _, payload = post(envoy, "/multipart-stream", "large-invalid", form(ORIGINAL)[:-17], media)
    assert status == 400 and binary[-6:] not in payload, (status, payload[:100])
    assert seen(origin, "large-invalid") is None
    print("Verified streamed multipart masking, late file block, and truncated form in Envoy")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--envoy", default="envoy")
    parser.add_argument("--origin", default="origin")
    parser.add_argument("scenario", choices=("decisions", "timeout", "unavailable"))
    args = parser.parse_args()
    wait_for_envoy(args.envoy)
    if args.scenario == "decisions":
        decisions(args.envoy, args.origin)
        streaming_upload(args.envoy, args.origin)
        return

    status, _, payload = post(args.envoy, "/inspect", args.scenario)
    expected = {"timeout": 504, "unavailable": 500}[args.scenario]
    assert status == expected, (status, payload)
    assert ORIGINAL not in payload and REPLY not in payload, payload
    assert seen(args.origin, args.scenario) is None
    print(f"Verified {args.scenario} fails closed with HTTP {status}")


if __name__ == "__main__":
    main()
