#!/usr/bin/env python3
"""Read one celld Prometheus histogram and report per-outcome quantiles."""

import argparse
import json
import re
import urllib.request


LABEL = re.compile(r'(\w+)="((?:\\.|[^"])*)"')


def labels(raw):
    return {
        key: bytes(value, "utf-8").decode("unicode_escape")
        for key, value in LABEL.findall(raw)
    }


def quantile(buckets, count, fraction):
    if count <= 0:
        return None
    rank = fraction * count
    lower_bound = 0.0
    lower_count = 0
    for upper_bound, bucket_count in sorted(buckets):
        if bucket_count >= rank:
            if bucket_count == lower_count:
                return upper_bound
            position = (rank - lower_count) / (bucket_count - lower_count)
            return lower_bound + (upper_bound - lower_bound) * position
        lower_bound = upper_bound
        lower_count = bucket_count
    # Prometheus returns the highest finite bucket when the quantile lands in
    # +Inf. That is a conservative bound for this benchmark output.
    return lower_bound if buckets else None


def rounded_ms(seconds):
    return None if seconds is None else round(seconds * 1000, 6)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument(
        "--metric",
        default="celld_queue_consumer_ack_confirmation_duration_seconds",
    )
    parser.add_argument("--queue", required=True)
    arguments = parser.parse_args()

    with urllib.request.urlopen(arguments.url, timeout=30) as response:
        exposition = response.read().decode("utf-8")

    metric = arguments.metric
    supported = f"# TYPE {metric} histogram" in exposition
    series = {}
    pattern = re.compile(
        rf"^{re.escape(metric)}(_bucket|_sum|_count)\{{([^}}]*)\}}\s+([^\s]+)$"
    )
    for line in exposition.splitlines():
        match = pattern.match(line)
        if not match:
            continue
        suffix, raw_labels, raw_value = match.groups()
        parsed_labels = labels(raw_labels)
        if parsed_labels.get("queue") != arguments.queue:
            continue
        outcome = parsed_labels.get("outcome", "unknown")
        item = series.setdefault(outcome, {"buckets": [], "sum": 0.0, "count": 0})
        if suffix == "_bucket":
            upper = parsed_labels.get("le")
            if upper != "+Inf":
                item["buckets"].append((float(upper), int(float(raw_value))))
        elif suffix == "_sum":
            item["sum"] = float(raw_value)
        else:
            item["count"] = int(float(raw_value))

    outcomes = {}
    for outcome, item in sorted(series.items()):
        count = item["count"]
        outcomes[outcome] = {
            "count": count,
            "meanMs": rounded_ms(item["sum"] / count) if count else None,
            "p50Ms": rounded_ms(quantile(item["buckets"], count, 0.50)),
            "p95Ms": rounded_ms(quantile(item["buckets"], count, 0.95)),
            "p99Ms": rounded_ms(quantile(item["buckets"], count, 0.99)),
        }

    print(json.dumps({
        "supported": supported,
        "queue": arguments.queue,
        "quantileMethod": "Prometheus cumulative-bucket linear interpolation",
        "outcomes": outcomes,
    }, separators=(",", ":")))


if __name__ == "__main__":
    main()
