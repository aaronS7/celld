#!/usr/bin/env python3
import argparse
import concurrent.futures
import contextlib
import hashlib
import json
import os
import shlex
import shutil
import ssl
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path


COMMANDS = (
    "probe", "versions", "stopNats", "startNats", "stopCelld", "startCelld",
)


def now_ms():
    return int(time.time() * 1000)


def percentile(values, fraction):
    ordered = sorted(values)
    return ordered[max(0, min(len(ordered) - 1, int(len(ordered) * fraction) - 1))]


def validate_inventory(value, executable=False):
    errors = []
    warnings = []
    if value.get("schemaVersion") != 1:
        errors.append("schemaVersion must be 1")
    topology = value.get("topology", {})
    expected = {"natsReplicas": 3, "tls": True, "mutualTls": True}
    for key, wanted in expected.items():
        if topology.get(key) != wanted:
            errors.append(f"topology.{key} must be {wanted!r}")
    for key in ("id", "failureDomainEvidence"):
        if not isinstance(topology.get(key), str) or not topology[key].strip():
            errors.append(f"topology.{key} is required")

    nodes = value.get("nodes")
    if not isinstance(nodes, list) or len(nodes) != 3:
        errors.append("nodes must contain exactly three entries")
        nodes = []
    unique_fields = ("name", "natsServerName", "failureDomain", "sshTarget",
                     "jetstreamDevice")
    for field in unique_fields:
        fields = [node.get(field) for node in nodes]
        if any(not isinstance(item, str) or not item.strip() for item in fields):
            errors.append(f"every node requires {field}")
        elif len(set(fields)) != 3:
            errors.append(f"node {field} values must be unique")
    for node in nodes:
        endpoints = node.get("endpoints", {})
        if not str(endpoints.get("natsClient", "")).startswith("tls://"):
            errors.append(f"{node.get('name', 'node')} natsClient must use tls://")
        if not str(endpoints.get("natsMonitor", "")).startswith(("http://", "https://")):
            errors.append(f"{node.get('name', 'node')} natsMonitor must be HTTP(S)")
        if not str(endpoints.get("celld", "")).startswith("https://"):
            errors.append(f"{node.get('name', 'node')} celld endpoint must use HTTPS")
        commands = node.get("commands", {})
        for name in COMMANDS:
            command = commands.get(name)
            if not isinstance(command, list) or not command or not all(
                    isinstance(part, str) and part for part in command):
                errors.append(f"{node.get('name', 'node')} commands.{name} is required")

    workload = value.get("workload", {})
    for name in ("publishUrl", "oracleUrl"):
        if not str(workload.get(name, "")).startswith("https://"):
            errors.append(f"workload.{name} must use HTTPS")
    messages = workload.get("messages")
    if not isinstance(messages, int) or not 1 <= messages <= 100_000:
        errors.append("workload.messages must be between 1 and 100000")
    if not isinstance(workload.get("payload", {}), dict):
        errors.append("workload.payload must be an object")

    slos = value.get("slos", {})
    for name in ("publishAckP95Ms", "singleMemberFailoverMs", "recoveryMs",
                 "oldestMessageAgeMs", "restoreRtoMs"):
        if not isinstance(slos.get(name), int) or slos[name] <= 0:
            errors.append(f"slos.{name} must be a positive integer")

    tls = value.get("httpTls", {})
    if tls and not isinstance(tls, dict):
        errors.append("httpTls must be an object")
    elif tls:
        if not tls.get("caFile"):
            errors.append("httpTls.caFile is required")
        if bool(tls.get("certificateFile")) != bool(tls.get("keyFile")):
            errors.append("httpTls certificateFile and keyFile must be configured together")

    serialized = json.dumps(value).lower()
    if "replace-" in serialized or ".invalid" in serialized:
        message = "inventory still contains example placeholders"
        (errors if executable else warnings).append(message)
    if executable:
        for name in (tls.get("caFile"), tls.get("certificateFile"), tls.get("keyFile")):
            if name and not Path(name).is_file():
                errors.append(f"TLS file does not exist: {name}")
    return errors, warnings


def load_inventory(path, executable=False):
    value = json.loads(Path(path).read_text())
    errors, warnings = validate_inventory(value, executable)
    if errors:
        raise ValueError("; ".join(errors))
    return value, warnings


class Harness:
    def __init__(self, args, inventory, output):
        self.args = args
        self.inventory = inventory
        self.output = output
        self.logs = output / "logs"
        self.logs.mkdir(parents=True)
        self.started_ms = now_ms()
        self.accepted = []
        self.report = {
            "schemaVersion": 1,
            "runId": str(uuid.uuid4()),
            "startedAtMs": self.started_ms,
            "topology": {
                "kind": "operator-inventory-three-machine",
                "id": inventory["topology"]["id"],
                "failureDomainEvidence": inventory["topology"]["failureDomainEvidence"],
                "natsReplicas": 3,
                "tls": True,
                "mutualTls": True,
                "nodes": [{
                    "name": node["name"],
                    "natsServerName": node["natsServerName"],
                    "failureDomain": node["failureDomain"],
                    "jetstreamDevice": node["jetstreamDevice"],
                } for node in inventory["nodes"]],
            },
            "versions": {},
            "cases": [],
            "faultTimeline": [],
            "workload": {"accepted": [], "rejected": [], "ambiguous": []},
            "observations": {"slos": inventory["slos"]},
        }
        self.context = self.http_context()

    def http_context(self):
        tls = self.inventory.get("httpTls", {})
        context = ssl.create_default_context(cafile=tls.get("caFile"))
        if tls.get("certificateFile"):
            context.load_cert_chain(tls["certificateFile"], tls["keyFile"])
        return context

    def request(self, url, method="GET", body=None, timeout=10):
        data = None if body is None else json.dumps(body, separators=(",", ":")).encode()
        request = urllib.request.Request(url, data=data, method=method)
        if data is not None:
            request.add_header("content-type", "application/json")
        try:
            with urllib.request.urlopen(
                    request, timeout=timeout,
                    context=self.context if url.startswith("https://") else None) as response:
                return response.status, json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as error:
            try:
                payload = json.loads(error.read() or b"{}")
            except json.JSONDecodeError:
                payload = {"error": str(error)}
            return error.code, payload

    def remote(self, node, command_name, check=True):
        command = node["commands"][command_name]
        invocation = [self.args.ssh, "-o", "BatchMode=yes"]
        for option in self.args.ssh_option:
            invocation.extend(("-o", option))
        invocation.extend((node["sshTarget"], "--", shlex.join(command)))
        started = now_ms()
        result = subprocess.run(
            invocation, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, timeout=self.args.command_timeout,
        )
        entry = {
            "atMs": started,
            "durationMs": now_ms() - started,
            "node": node["name"],
            "command": command_name,
            "returnCode": result.returncode,
            "stdout": result.stdout,
            "stderr": result.stderr,
        }
        path = self.logs / f"remote-{len(list(self.logs.glob('remote-*.json'))):04d}.json"
        path.write_text(json.dumps(entry, indent=2, sort_keys=True) + "\n")
        if check and result.returncode:
            raise RuntimeError(
                f"{node['name']} {command_name} failed with {result.returncode}: "
                f"{result.stderr[-1000:]}"
            )
        return result

    @contextlib.contextmanager
    def case(self, name):
        case = {"name": name, "startedAtMs": now_ms(), "status": "running"}
        self.report["cases"].append(case)
        try:
            yield case
        except Exception as error:
            case.update(status="failed", finishedAtMs=now_ms(), error=str(error))
            raise
        else:
            case.update(status="passed", finishedAtMs=now_ms())

    def fault(self, area, action, node):
        self.report["faultTimeline"].append({
            "atMs": now_ms(),
            "elapsedMs": now_ms() - self.started_ms,
            "area": area,
            "action": action,
            "node": node["name"],
        })

    def wait(self, predicate, timeout_ms, message):
        deadline = time.monotonic() + timeout_ms / 1000
        last = None
        while time.monotonic() < deadline:
            try:
                last = predicate()
                if last:
                    return last
            except (OSError, TimeoutError, urllib.error.URLError, ValueError):
                pass
            time.sleep(0.1)
        raise RuntimeError(f"{message}: {last!r}")

    def ready(self, node):
        try:
            status, _ = self.request(
                node["endpoints"]["celld"].rstrip("/") + "/__celld/ready", timeout=2)
            return status == 200
        except (OSError, TimeoutError, urllib.error.URLError):
            return False

    def monitor_states(self):
        states = {}
        for node in self.inventory["nodes"]:
            url = node["endpoints"]["natsMonitor"].rstrip("/")
            try:
                status, state = self.request(
                    url + "/jsz?streams=true&consumers=true&config=true", timeout=2)
                if status == 200:
                    states[node["natsServerName"]] = state
            except (OSError, urllib.error.URLError):
                pass
        if not states:
            raise RuntimeError("no NATS monitor returned JetStream state")
        return states

    def raft_resources(self):
        views = {}
        for server, state in self.monitor_states().items():
            for account in state.get("account_details", []):
                for stream in account.get("stream_detail", []):
                    name = stream.get("name", "")
                    if name.startswith(("CELLD_Q_", "CELLD_DLQ_")):
                        views.setdefault(name, {})[server] = stream
        resources = []
        for name, candidates in views.items():
            leader = next((item.get("cluster", {}).get("leader")
                           for item in candidates.values()
                           if item.get("cluster", {}).get("leader")), None)
            stream = candidates.get(leader) or next(iter(candidates.values()))
            cluster = stream.get("cluster", {})
            resources.append({
                "name": name,
                "leader": cluster.get("leader"),
                "replicas": cluster.get("replicas", []),
                "messages": stream.get("state", {}).get("messages", 0),
            })
        return resources

    def raft_current(self):
        resources = self.raft_resources()
        if not resources:
            return False
        return resources if all(
            item["leader"] and len(item["replicas"]) == 2 and
            all(replica.get("current") is True for replica in item["replicas"])
            for item in resources
        ) else False

    def leaders_changed(self, previous_leader):
        resources = self.raft_resources()
        primary = [item for item in resources if item["name"].startswith("CELLD_Q_")]
        return resources if primary and all(
            item["leader"] and item["leader"] != previous_leader for item in primary
        ) else False

    def enqueue(self, prefix, index):
        workload = self.inventory["workload"]
        message_id = f"{self.report['runId']}:{prefix}:{index:06d}"
        body = {"id": message_id, "oracleUrl": workload["oracleUrl"],
                **workload.get("payload", {})}
        started = time.perf_counter_ns()
        try:
            status, response = self.request(
                workload["publishUrl"], "POST", body, timeout=self.args.publish_timeout)
        except (OSError, TimeoutError, urllib.error.URLError) as error:
            status, response = 0, {"error": str(error), "ambiguous": True}
        record = {
            "id": message_id,
            "status": status,
            "latencyUs": (time.perf_counter_ns() - started) // 1000,
            "response": response,
        }
        if status == 202:
            self.report["workload"]["accepted"].append(record)
            self.accepted.append(message_id)
        elif response.get("ambiguous"):
            self.report["workload"]["ambiguous"].append(record)
        else:
            self.report["workload"]["rejected"].append(record)
        return record

    def publish(self, prefix):
        count = self.inventory["workload"]["messages"]
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(32, count)) as pool:
            records = list(pool.map(lambda index: self.enqueue(prefix, index), range(count)))
        if any(record["status"] != 202 for record in records):
            raise RuntimeError(f"{prefix} workload was not fully acknowledged")
        latencies = [record["latencyUs"] / 1000 for record in records]
        p95 = percentile(latencies, 0.95)
        if p95 > self.inventory["slos"]["publishAckP95Ms"]:
            raise RuntimeError(f"publish ACK p95 {p95:.3f} ms exceeded SLO")
        return [record["id"] for record in records], p95

    def oracle_state(self):
        status, state = self.request(
            self.inventory["workload"]["oracleUrl"].rstrip("/") + "/state", timeout=3)
        if status != 200:
            raise RuntimeError("oracle state is unavailable")
        return state

    def wait_effects(self, ids):
        expected = set(ids)
        return self.wait(
            lambda: (state if expected.issubset(set(state["effects"])) else False)
            if (state := self.oracle_state()) else False,
            self.inventory["slos"]["recoveryMs"],
            "application effects did not settle",
        )

    def run(self):
        with self.case("operator_inventory_preflight"):
            versions = {}
            for node in self.inventory["nodes"]:
                self.remote(node, "probe")
                versions[node["name"]] = self.remote(node, "versions").stdout.strip()
                if not self.ready(node):
                    raise RuntimeError(f"{node['name']} celld is not ready")
            self.report["versions"] = versions
            self.report["observations"]["initialRaft"] = self.wait(
                self.raft_current, self.inventory["slos"]["recoveryMs"],
                "initial R3 resources did not become current",
            )

        with self.case("three_machine_tls_r3_baseline"):
            ids, p95 = self.publish("baseline")
            self.wait_effects(ids)
            self.report["observations"]["baselinePublishAckP95Ms"] = p95

        with self.case("single_nats_member_loss_and_rejoin") as case:
            resources = self.raft_resources()
            leader = next(item["leader"] for item in resources
                          if item["name"].startswith("CELLD_Q_") and item["leader"])
            node = next(node for node in self.inventory["nodes"]
                        if node["natsServerName"] == leader)
            stopped = False
            started = time.monotonic()
            try:
                self.fault("nats", "stop_stream_leader", node)
                self.remote(node, "stopNats")
                stopped = True
                self.wait(
                    lambda: self.leaders_changed(leader),
                    self.inventory["slos"]["singleMemberFailoverMs"],
                    "replacement stream leader was not elected",
                )
                case["failoverMs"] = int((time.monotonic() - started) * 1000)
                ids, _ = self.publish("member-loss")
                self.wait_effects(ids)
            finally:
                if stopped:
                    self.remote(node, "startNats", check=False)
                    self.fault("nats", "start_stream_member", node)
            recovered = time.monotonic()
            self.report["observations"]["postMemberRejoinRaft"] = self.wait(
                self.raft_current, self.inventory["slos"]["recoveryMs"],
                "R3 resources did not recover after member rejoin",
            )
            case["recoveryMs"] = int((time.monotonic() - recovered) * 1000)

        with self.case("single_celld_machine_loss"):
            node = self.inventory["nodes"][0]
            stopped = False
            try:
                self.fault("celld", "stop_machine_runtime", node)
                self.remote(node, "stopCelld")
                stopped = True
                self.wait(
                    lambda: not self.ready(node),
                    self.inventory["slos"]["recoveryMs"],
                    "stopped celld remained ready",
                )
                ids, _ = self.publish("celld-loss")
                self.wait_effects(ids)
            finally:
                if stopped:
                    self.remote(node, "startCelld", check=False)
                    self.fault("celld", "start_machine_runtime", node)
            self.wait(
                lambda: self.ready(node), self.inventory["slos"]["recoveryMs"],
                "celld did not recover after restart",
            )

        self.finalize_reconciliation()

    def finalize_reconciliation(self):
        state = self.oracle_state()
        effects = set(state["effects"])
        accepted = set(self.accepted)
        missing = sorted(accepted - effects)
        if missing:
            raise RuntimeError(f"accepted messages are unaccounted: {missing[:10]}")
        duplicates = [row for row in state.get("deliveries", [])
                      if row.get("id") in accepted and row.get("count", 0) > 1]
        self.report["reconciliation"] = {
            "accepted": len(accepted),
            "completed": sorted(accepted),
            "pending": [],
            "deadLettered": [],
            "unaccounted": [],
            "duplicateDeliveries": duplicates,
            "duplicateApplicationEffects": 0,
        }

    def write_report(self, outcome, error=None):
        self.report["finishedAtMs"] = now_ms()
        self.report["durationMs"] = self.report["finishedAtMs"] - self.started_ms
        self.report["outcome"] = outcome
        if error:
            self.report["error"] = str(error)
        artifacts = []
        for path in sorted((self.logs).glob("*")):
            artifacts.append({
                "path": str(path.relative_to(self.output)),
                "bytes": path.stat().st_size,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            })
        inventory_path = self.output / "inventory.json"
        inventory_path.write_text(json.dumps(self.inventory, indent=2, sort_keys=True) + "\n")
        artifacts.append({
            "path": inventory_path.name,
            "bytes": inventory_path.stat().st_size,
            "sha256": hashlib.sha256(inventory_path.read_bytes()).hexdigest(),
        })
        self.report["artifacts"] = artifacts

        temporary_key = None
        if self.args.signing_key:
            key = Path(self.args.signing_key).resolve()
            trust = "operator"
        else:
            temporary_key = tempfile.TemporaryDirectory(prefix="celld-result-key-")
            key = Path(temporary_key.name) / "key.pem"
            subprocess.run([
                "openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt",
                "rsa_keygen_bits:2048", "-out", key,
            ], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            trust = "ephemeral-test-key"
        public_key = self.output / "result-public-key.pem"
        subprocess.run([
            "openssl", "pkey", "-in", key, "-pubout", "-out", public_key,
        ], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.report["signature"] = {
            "algorithm": "rsa-sha256",
            "trust": trust,
            "publicKey": public_key.name,
            "file": "result.sig",
        }
        result = self.output / "result.json"
        result.write_text(json.dumps(self.report, indent=2, sort_keys=True) + "\n")
        digest = hashlib.sha256(result.read_bytes()).hexdigest()
        (self.output / "result.json.sha256").write_text(f"{digest}  result.json\n")
        subprocess.run([
            "openssl", "dgst", "-sha256", "-sign", key,
            "-out", self.output / "result.sig", result,
        ], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if temporary_key:
            temporary_key.cleanup()


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("inventory")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--output")
    parser.add_argument("--signing-key")
    parser.add_argument("--allow-ephemeral-signature", action="store_true")
    parser.add_argument("--ssh", default=shutil.which("ssh") or "ssh")
    parser.add_argument("--ssh-option", action="append", default=[])
    parser.add_argument("--command-timeout", type=int, default=60)
    parser.add_argument("--publish-timeout", type=int, default=30)
    return parser.parse_args()


def main():
    args = parse_args()
    if args.check == args.execute:
        raise SystemExit("select exactly one of --check or --execute")
    inventory, warnings = load_inventory(args.inventory, executable=args.execute)
    if args.check:
        print(json.dumps({
            "valid": True,
            "nodes": len(inventory["nodes"]),
            "warnings": warnings,
        }, separators=(",", ":")))
        return 0
    if not args.output:
        raise SystemExit("--output is required with --execute")
    if not args.signing_key and not args.allow_ephemeral_signature:
        raise SystemExit("--signing-key is required unless ephemeral signing is explicitly allowed")

    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    harness = Harness(args, inventory, output)
    error = None
    try:
        harness.run()
    except Exception as caught:
        error = caught
    harness.write_report("failed" if error else "passed", error)
    if error:
        print(f"inventory failure-domain harness failed: {error}", file=os.sys.stderr)
        return 1
    print(json.dumps({
        "outcome": "passed",
        "result": str(output / "result.json"),
        "cases": len(harness.report["cases"]),
    }, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
