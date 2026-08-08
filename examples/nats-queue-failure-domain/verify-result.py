#!/usr/bin/env python3
import argparse
import hashlib
import json
import subprocess
from pathlib import Path


REQUIRED = {
    "schemaVersion", "runId", "startedAtMs", "finishedAtMs", "durationMs",
    "outcome", "topology", "versions", "cases", "faultTimeline", "workload",
    "artifacts", "signature",
}


def verify(directory, require_operator=False):
    directory = Path(directory).resolve()
    result = directory / "result.json"
    report = json.loads(result.read_text())
    missing = sorted(REQUIRED - report.keys())
    if missing:
        raise ValueError(f"result is missing required fields: {missing}")
    if report["schemaVersion"] != 1 or report["outcome"] not in {"passed", "failed"}:
        raise ValueError("result has an unsupported schema version or outcome")
    if not report["cases"] or any(case.get("status") not in {"passed", "failed"}
                                  for case in report["cases"]):
        raise ValueError("result cases are empty or malformed")
    signature = report["signature"]
    if signature.get("algorithm") != "rsa-sha256":
        raise ValueError("result uses an unsupported signature algorithm")
    if require_operator and signature.get("trust") != "operator":
        raise ValueError("release result was not signed by an operator key")
    expected = (directory / "result.json.sha256").read_text().split()[0]
    actual = hashlib.sha256(result.read_bytes()).hexdigest()
    if expected != actual:
        raise ValueError("result checksum does not match")
    subprocess.run([
        "openssl", "dgst", "-sha256", "-verify",
        str(directory / signature["publicKey"]), "-signature",
        str(directory / signature["file"]), str(result),
    ], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    for artifact in report["artifacts"]:
        path = directory / artifact["path"]
        if path.stat().st_size != artifact["bytes"]:
            raise ValueError(f"artifact size does not match: {artifact['path']}")
        if hashlib.sha256(path.read_bytes()).hexdigest() != artifact["sha256"]:
            raise ValueError(f"artifact checksum does not match: {artifact['path']}")
    return report


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("result_directory")
    parser.add_argument("--require-operator-signature", action="store_true")
    args = parser.parse_args()
    report = verify(args.result_directory, args.require_operator_signature)
    print(json.dumps({
        "verified": True,
        "runId": report["runId"],
        "outcome": report["outcome"],
        "cases": len(report["cases"]),
    }, separators=(",", ":")))


if __name__ == "__main__":
    main()
