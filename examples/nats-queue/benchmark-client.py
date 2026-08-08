#!/usr/bin/env python3
"""Measure celld HTTP-to-durable-ACK latency over one keep-alive connection."""

import argparse
import http.client
import json
import math
import time


def percentile(sorted_values, fraction):
    index = min(len(sorted_values) - 1, math.floor(fraction * len(sorted_values)))
    return sorted_values[index]


def summary(samples_ns):
    values = sorted(value / 1_000_000 for value in samples_ns)
    return {
        "samples": len(values),
        "min": round(values[0], 3),
        "mean": round(sum(values) / len(values), 3),
        "p50": round(percentile(values, 0.50), 3),
        "p95": round(percentile(values, 0.95), 3),
        "p99": round(percentile(values, 0.99), 3),
        "max": round(values[-1], 3),
    }


def request(connection, path, body):
    started = time.perf_counter_ns()
    connection.request(
        "POST",
        path,
        body=body,
        headers={"content-type": "application/json"},
    )
    response = connection.getresponse()
    payload = response.read()
    finished = time.perf_counter_ns()
    if response.status < 200 or response.status >= 300:
        raise RuntimeError(
            f"POST {path} returned HTTP {response.status}: {payload.decode(errors='replace')}"
        )
    return finished - started


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--samples", type=int, default=300)
    parser.add_argument("--payload-bytes", type=int, default=256)
    arguments = parser.parse_args()
    if arguments.samples < 1:
        parser.error("--samples must be positive")

    connection = http.client.HTTPConnection(arguments.host, arguments.port, timeout=30)
    warmup_body = json.dumps({"probe": "warmup"}, separators=(",", ":"))
    for _ in range(20):
        request(connection, "/benchmark/noop", warmup_body)

    baseline_ns = []
    ack_ns = []
    estimated_ns = []
    for index in range(arguments.samples):
        publish_body = json.dumps(
            {
                "target": "acks",
                "runId": f"http-ack-{index}",
                "count": 1,
                "batchSize": 1,
                "concurrency": 1,
                "payloadBytes": arguments.payload_bytes,
            },
            separators=(",", ":"),
        )
        baseline = request(connection, "/benchmark/noop", publish_body)
        acknowledged = request(connection, "/benchmark/publish", publish_body)
        baseline_ns.append(baseline)
        ack_ns.append(acknowledged)
        estimated_ns.append(max(0, acknowledged - baseline))

    print(
        json.dumps(
            {
                "samples": arguments.samples,
                "payloadBytes": arguments.payload_bytes,
                "httpNoopMs": summary(baseline_ns),
                "httpThroughPersistenceAckMs": summary(ack_ns),
                "estimatedQueueContributionMs": summary(estimated_ns),
                "method": "alternating requests over one HTTP/1.1 keep-alive connection",
            },
            separators=(",", ":"),
        )
    )


if __name__ == "__main__":
    main()
