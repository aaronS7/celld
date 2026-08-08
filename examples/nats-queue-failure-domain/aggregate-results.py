#!/usr/bin/env python3
import argparse
import importlib.util
import json
from pathlib import Path


def load_verifier():
    path = Path(__file__).with_name("verify-result.py")
    spec = importlib.util.spec_from_file_location("celld_verify_result", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.verify


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("results", nargs="+")
    parser.add_argument("--require-operator-signature", action="store_true")
    parser.add_argument("--output")
    args = parser.parse_args()
    verify = load_verifier()
    reports = [verify(path, args.require_operator_signature) for path in args.results]
    summary = {
        "schemaVersion": 1,
        "runs": [{
            "runId": report["runId"],
            "outcome": report["outcome"],
            "topology": report["topology"]["kind"],
            "durationMs": report["durationMs"],
            "cases": len(report["cases"]),
        } for report in reports],
        "passed": sum(report["outcome"] == "passed" for report in reports),
        "failed": sum(report["outcome"] == "failed" for report in reports),
    }
    encoded = json.dumps(summary, indent=2, sort_keys=True) + "\n"
    if args.output:
        Path(args.output).write_text(encoded)
    else:
        print(encoded, end="")
    if summary["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
