#!/usr/bin/env python3
import argparse
import asyncio
import json


class FaultState:
    def __init__(self):
        self.severed = False
        self.blackhole = False
        self.delay_ms = 0
        self.drop_every = 0
        self.chunks = 0
        self.connections = set()

    async def configure(self, body):
        self.severed = bool(body.get("severed", self.severed))
        self.blackhole = bool(body.get("blackhole", self.blackhole))
        self.delay_ms = max(0, int(body.get("delayMs", self.delay_ms)))
        self.drop_every = max(0, int(body.get("dropEvery", self.drop_every)))
        if body.get("closeExisting"):
            for writer in list(self.connections):
                writer.close()
            await asyncio.gather(
                *(writer.wait_closed() for writer in list(self.connections)),
                return_exceptions=True,
            )

    def snapshot(self):
        return {
            "severed": self.severed,
            "blackhole": self.blackhole,
            "delayMs": self.delay_ms,
            "dropEvery": self.drop_every,
            "connections": len(self.connections) // 2,
        }


async def pipe(reader, writer, state):
    try:
        while data := await reader.read(65536):
            if state.blackhole:
                continue
            state.chunks += 1
            if state.drop_every and state.chunks % state.drop_every == 0:
                continue
            if state.delay_ms:
                await asyncio.sleep(state.delay_ms / 1000)
            writer.write(data)
            await writer.drain()
    finally:
        writer.close()


async def proxy_connection(reader, writer, state, target_host, target_port):
    if state.severed:
        writer.close()
        await writer.wait_closed()
        return
    try:
        upstream_reader, upstream_writer = await asyncio.open_connection(
            target_host, target_port)
    except OSError:
        writer.close()
        await writer.wait_closed()
        return
    state.connections.update((writer, upstream_writer))
    try:
        await asyncio.gather(
            pipe(reader, upstream_writer, state),
            pipe(upstream_reader, writer, state),
        )
    finally:
        state.connections.discard(writer)
        state.connections.discard(upstream_writer)
        writer.close()
        upstream_writer.close()


async def control_connection(reader, writer, state):
    try:
        head = await reader.readuntil(b"\r\n\r\n")
        first, *headers = head.decode("latin1").split("\r\n")
        method, path, _ = first.split(" ", 2)
        lengths = [line.split(":", 1)[1].strip() for line in headers
                   if line.lower().startswith("content-length:")]
        body = await reader.readexactly(int(lengths[0])) if lengths else b""
        if method == "POST" and path == "/fault":
            await state.configure(json.loads(body or b"{}"))
            status = "200 OK"
            response = state.snapshot()
        elif method == "GET" and path == "/state":
            status = "200 OK"
            response = state.snapshot()
        else:
            status = "404 Not Found"
            response = {"error": "not found"}
    except Exception as error:
        status = "400 Bad Request"
        response = {"error": str(error)}
    encoded = json.dumps(response, separators=(",", ":")).encode()
    writer.write(
        f"HTTP/1.1 {status}\r\nContent-Type: application/json\r\n"
        f"Content-Length: {len(encoded)}\r\nConnection: close\r\n\r\n".encode()
        + encoded
    )
    await writer.drain()
    writer.close()
    await writer.wait_closed()


async def main_async(args):
    state = FaultState()
    proxy = await asyncio.start_server(
        lambda reader, writer: proxy_connection(
            reader, writer, state, args.target_host, args.target_port),
        args.listen, args.port,
    )
    control = await asyncio.start_server(
        lambda reader, writer: control_connection(reader, writer, state),
        args.listen, args.control_port,
    )
    async with proxy, control:
        await asyncio.gather(proxy.serve_forever(), control.serve_forever())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--listen", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--target-host", default="127.0.0.1")
    parser.add_argument("--target-port", type=int, required=True)
    parser.add_argument("--control-port", type=int, required=True)
    asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    main()
