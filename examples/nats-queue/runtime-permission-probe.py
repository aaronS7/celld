#!/usr/bin/env python3
"""Prove runtime credentials cannot publish JetStream management requests."""

import argparse
import json
import socket


def read_line(sock, buffered):
    while b"\r\n" not in buffered[0]:
        chunk = sock.recv(65536)
        if not chunk:
            raise RuntimeError("NATS closed the connection")
        buffered[0] += chunk
    line, buffered[0] = buffered[0].split(b"\r\n", 1)
    return line


def management_denied(host, port, user, password, subject, payload):
    with socket.create_connection((host, port), timeout=2) as sock:
        sock.settimeout(2)
        buffered = [b""]
        info = read_line(sock, buffered)
        if not info.startswith(b"INFO "):
            raise RuntimeError(f"expected NATS INFO, got {info!r}")
        connect = json.dumps(
            {"verbose": False, "pedantic": True, "user": user, "pass": password}
        ).encode()
        sock.sendall(b"CONNECT " + connect + b"\r\nPING\r\n")
        while read_line(sock, buffered) != b"PONG":
            pass
        inbox = b"_INBOX.celld_permission_probe"
        body = json.dumps(payload, separators=(",", ":")).encode()
        command = (
            b"SUB "
            + inbox
            + b" 1\r\nPUB "
            + subject.encode()
            + b" "
            + inbox
            + b" "
            + str(len(body)).encode()
            + b"\r\n"
            + body
            + b"\r\nPING\r\n"
        )
        sock.sendall(command)
        while True:
            line = read_line(sock, buffered)
            if line.startswith(b"-ERR") and b"Permissions Violation" in line:
                return
            if line.startswith(b"MSG "):
                size = int(line.rsplit(b" ", 1)[1])
                while len(buffered[0]) < size + 2:
                    buffered[0] += sock.recv(65536)
                response = json.loads(buffered[0][:size])
                if response.get("error", {}).get("code") == 403:
                    return
                raise RuntimeError(
                    f"management request {subject} was authorized: {response}"
                )
            if line == b"PONG":
                raise RuntimeError(f"management request {subject} was not explicitly denied")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password", required=True)
    args = parser.parse_args()
    requests = [
        (
            "$JS.API.STREAM.CREATE.CELLD_FORBIDDEN",
            {"name": "CELLD_FORBIDDEN", "subjects": ["celld.forbidden"]},
        ),
        ("$JS.API.STREAM.UPDATE.CELLD_FORBIDDEN", {"name": "CELLD_FORBIDDEN"}),
        ("$JS.API.STREAM.DELETE.CELLD_FORBIDDEN", {}),
        (
            "$JS.API.CONSUMER.CREATE.CELLD_FORBIDDEN.CELLD_FORBIDDEN",
            {"stream_name": "CELLD_FORBIDDEN", "config": {"durable_name": "nope"}},
        ),
        ("$JS.API.CONSUMER.DELETE.CELLD_FORBIDDEN.CELLD_FORBIDDEN", {}),
    ]
    for subject, payload in requests:
        management_denied(
            args.host, args.port, args.user, args.password, subject, payload
        )
    print("Runtime credential management requests were denied.")


if __name__ == "__main__":
    main()
