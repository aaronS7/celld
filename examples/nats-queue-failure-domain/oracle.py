#!/usr/bin/env python3
import argparse
import json
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        self.db.executescript("""
          PRAGMA journal_mode=WAL;
          CREATE TABLE IF NOT EXISTS effects (
            id TEXT PRIMARY KEY,
            first_attempt INTEGER NOT NULL,
            committed_at_ms INTEGER NOT NULL
          );
          CREATE TABLE IF NOT EXISTS deliveries (
            id TEXT PRIMARY KEY,
            count INTEGER NOT NULL,
            last_attempt INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL
          );
        """)

    def effect(self, message_id, attempt):
        now = int(time.time() * 1000)
        with self.lock, self.db:
            inserted = self.db.execute(
                "INSERT OR IGNORE INTO effects VALUES (?, ?, ?)",
                (message_id, attempt, now),
            ).rowcount == 1
            self.db.execute("""
              INSERT INTO deliveries VALUES (?, 1, ?, ?)
              ON CONFLICT(id) DO UPDATE SET count=count+1,
                last_attempt=excluded.last_attempt, updated_at_ms=excluded.updated_at_ms
            """, (message_id, attempt, now))
        return inserted

    def state(self):
        with self.lock:
            effects = [row[0] for row in self.db.execute(
                "SELECT id FROM effects ORDER BY id")]
            deliveries = [dict(zip(("id", "count", "lastAttempt"), row))
                          for row in self.db.execute(
                "SELECT id, count, last_attempt FROM deliveries ORDER BY id")]
        return {"effects": effects, "deliveries": deliveries}


def handler(store):
    class Handler(BaseHTTPRequestHandler):
        def reply(self, status, body):
            encoded = json.dumps(body, separators=(",", ":")).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self):
            if self.path == "/health":
                self.reply(200, {"ok": True})
            elif self.path == "/state":
                self.reply(200, store.state())
            else:
                self.reply(404, {"error": "not found"})

        def do_POST(self):
            if self.path != "/effect":
                self.reply(404, {"error": "not found"})
                return
            try:
                size = int(self.headers.get("content-length", "0"))
                body = json.loads(self.rfile.read(size))
                message_id = body["id"]
                attempt = int(body["attempts"])
                if not isinstance(message_id, str) or not message_id:
                    raise ValueError("invalid id")
            except (KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
                self.reply(400, {"error": str(error)})
                return
            inserted = store.effect(message_id, attempt)
            self.reply(200, {"committed": inserted, "duplicate": not inserted})

        def log_message(self, *_args):
            pass

    return Handler


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--listen", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--database", required=True)
    args = parser.parse_args()
    server = ThreadingHTTPServer((args.listen, args.port), handler(Store(args.database)))
    server.serve_forever()


if __name__ == "__main__":
    main()
