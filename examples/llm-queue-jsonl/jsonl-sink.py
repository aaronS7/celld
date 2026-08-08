#!/usr/bin/env python3
"""Loopback HTTP sink that appends idempotent, fsynced JSONL records."""

import argparse
import hmac
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


MAX_BODY_BYTES = 1024 * 1024


class JsonlStore:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.work_ids = set()
        self._repair_and_load()

    def _repair_and_load(self):
        self.path.touch(mode=0o600, exist_ok=True)
        with self.path.open("r+b") as output:
            contents = output.read()
            if contents and not contents.endswith(b"\n"):
                last_newline = contents.rfind(b"\n")
                valid_length = last_newline + 1 if last_newline >= 0 else 0
                output.truncate(valid_length)
                contents = contents[:valid_length]
                output.flush()
                os.fsync(output.fileno())
        for line_number, line in enumerate(contents.splitlines(), 1):
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as error:
                raise RuntimeError(
                    f"invalid complete JSONL record at line {line_number}: {error}"
                ) from error
            work_id = record.get("workId") if isinstance(record, dict) else None
            if not isinstance(work_id, str) or not work_id:
                raise RuntimeError(f"JSONL line {line_number} has no workId")
            self.work_ids.add(work_id)

    def append(self, record):
        work_id = record.get("workId") if isinstance(record, dict) else None
        if not isinstance(work_id, str) or not work_id:
            raise ValueError("record must contain a non-empty string workId")
        encoded = (
            json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
        ).encode("utf-8")
        if len(encoded) > MAX_BODY_BYTES:
            raise ValueError("encoded JSONL record is too large")

        with self.lock:
            if work_id in self.work_ids:
                return False
            descriptor = os.open(
                self.path,
                os.O_WRONLY | os.O_APPEND | os.O_CREAT,
                0o600,
            )
            try:
                offset = 0
                while offset < len(encoded):
                    offset += os.write(descriptor, encoded[offset:])
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            self.work_ids.add(work_id)
            return True

    def count(self):
        with self.lock:
            return len(self.work_ids)


class Handler(BaseHTTPRequestHandler):
    server_version = "celld-jsonl-sink/1"

    def send_json(self, status, value):
        body = json.dumps(value, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self.send_json(200, {"ok": True, "records": self.server.store.count()})
        else:
            self.send_json(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/append":
            self.send_json(404, {"error": "not found"})
            return
        authorization = self.headers.get("authorization", "")
        expected = f"Bearer {self.server.token}"
        if not hmac.compare_digest(authorization, expected):
            self.send_json(401, {"error": "unauthorized"})
            return
        try:
            length = int(self.headers.get("content-length", "0"))
        except ValueError:
            self.send_json(400, {"error": "invalid content-length"})
            return
        if length < 1 or length > MAX_BODY_BYTES:
            self.send_json(413, {"error": "request body is empty or too large"})
            return
        try:
            record = json.loads(self.rfile.read(length))
            if not isinstance(record, dict):
                raise ValueError("record must be a JSON object")
            appended = self.server.store.append(record)
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as error:
            self.send_json(400, {"error": str(error)})
            return
        self.send_json(200, {
            "ok": True,
            "appended": appended,
            "duplicate": not appended,
            "workId": record["workId"],
        })

    def log_message(self, message, *arguments):
        print(f"jsonl-sink {self.address_string()} {message % arguments}", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=19688)
    parser.add_argument("--output", required=True)
    parser.add_argument("--token", required=True)
    arguments = parser.parse_args()

    server = ThreadingHTTPServer((arguments.host, arguments.port), Handler)
    server.store = JsonlStore(arguments.output)
    server.token = arguments.token
    print(
        f"JSONL sink listening on {arguments.host}:{arguments.port}; "
        f"output={server.store.path}",
        flush=True,
    )
    server.serve_forever()


if __name__ == "__main__":
    main()
