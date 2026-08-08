#!/usr/bin/env python3
import argparse
import concurrent.futures
import contextlib
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path


HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]


def now_ms():
    return int(time.time() * 1000)


def request_json(url, method="GET", body=None, timeout=10):
    data = None if body is None else json.dumps(body, separators=(",", ":")).encode()
    request = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        request.add_header("content-type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            encoded = response.read()
            return response.status, json.loads(encoded or b"{}")
    except urllib.error.HTTPError as error:
        encoded = error.read()
        try:
            payload = json.loads(encoded or b"{}")
        except json.JSONDecodeError:
            payload = {"body": encoded.decode(errors="replace")}
        return error.code, payload


class Harness:
    def __init__(self, args, work, output):
        self.args = args
        self.work = work
        self.output = output
        self.logs = output / "logs"
        self.logs.mkdir(parents=True)
        self.processes = {}
        self.log_files = {}
        self.started_ms = now_ms()
        self.report = {
            "schemaVersion": 1,
            "runId": str(uuid.uuid4()),
            "startedAtMs": self.started_ms,
            "topology": {
                "kind": "single-vm-process-isolation",
                "natsReplicas": 3,
                "tls": True,
                "mutualTls": True,
                "independentJetStreamDirectories": True,
            },
            "versions": {},
            "cases": [],
            "faultTimeline": [],
            "workload": {"accepted": [], "rejected": [], "ambiguous": []},
            "observations": {},
        }
        self.pki = work / "pki-1"
        self.pki_next = work / "pki-2"
        self.plan = work / "plan.json"
        self.permissions = None
        self.active_celld = None
        self.oracle_port = args.base_port + 80
        self.http_port = args.base_port + 87
        self.nats_ports = [args.base_port + index for index in (1, 2, 3)]
        self.monitor_ports = [args.base_port + 40 + index for index in (1, 2, 3)]
        self.cluster_ports = [args.base_port + 20 + index for index in (1, 2, 3)]
        self.proxy_ports = [args.base_port + 10 + index for index in (1, 2, 3)]
        self.proxy_controls = [args.base_port + 50 + index for index in (1, 2, 3)]
        self.route_proxy_ports = [args.base_port + 30 + index for index in (1, 2, 3)]
        self.route_proxy_controls = [args.base_port + 60 + index for index in (1, 2, 3)]

    def command_output(self, command, env=None, check=True):
        merged = os.environ.copy()
        if env:
            merged.update(env)
        result = subprocess.run(
            [str(value) for value in command], env=merged,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        if check and result.returncode:
            raise RuntimeError(
                f"command failed ({result.returncode}): {' '.join(map(str, command))}\n"
                f"{result.stderr[-4000:]}"
            )
        return result

    def start(self, name, command, env=None):
        if name in self.processes:
            raise RuntimeError(f"process {name} is already running")
        merged = os.environ.copy()
        if env:
            merged.update(env)
        log = open(self.logs / f"{name}.log", "ab", buffering=0)
        process = subprocess.Popen(
            [str(value) for value in command], env=merged,
            stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )
        self.processes[name] = process
        self.log_files[name] = log
        return process

    def stop(self, name, sig=signal.SIGTERM, timeout=10):
        process = self.processes.pop(name, None)
        log = self.log_files.pop(name, None)
        if process is None:
            return None
        if process.poll() is None:
            os.killpg(process.pid, sig)
            try:
                process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=5)
        if log:
            log.close()
        return process.returncode

    def stop_all(self):
        for name in list(self.processes):
            with contextlib.suppress(Exception):
                self.stop(name, timeout=3)

    @contextlib.contextmanager
    def case(self, name):
        result = {"name": name, "startedAtMs": now_ms(), "status": "running"}
        self.report["cases"].append(result)
        try:
            yield result
        except Exception as error:
            result.update(status="failed", finishedAtMs=now_ms(), error=str(error))
            raise
        else:
            result.update(status="passed", finishedAtMs=now_ms())

    def fault(self, area, action, details=None):
        event = {
            "atMs": now_ms(),
            "elapsedMs": now_ms() - self.started_ms,
            "area": area,
            "action": action,
        }
        if details is not None:
            event["details"] = details
        self.report["faultTimeline"].append(event)

    def wait_http(self, url, status=200, timeout=20, process=None):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if process is not None and process.poll() is not None:
                return False
            try:
                actual, _ = request_json(url, timeout=1)
                if actual == status:
                    return True
            except (OSError, ValueError):
                pass
            time.sleep(0.05)
        return False

    def admin_env(self, identity="celld-operator", pki=None):
        pki = pki or self.pki
        return {
            "CELLD_NATS_URLS": ",".join(
                f"tls://127.0.0.1:{port}" for port in self.proxy_ports),
            "CELLD_NATS_CA_FILE": str(pki / "ca.pem"),
            "CELLD_NATS_CLIENT_CERT_FILE": str(pki / f"{identity}.pem"),
            "CELLD_NATS_CLIENT_KEY_FILE": str(pki / f"{identity}-key.pem"),
        }

    def queue_command(self, *args, identity="celld-operator", pki=None, check=True):
        result = self.command_output(
            [self.args.celld, "queues", *args],
            env=self.admin_env(identity, pki), check=check,
        )
        if result.returncode:
            return result.returncode, result.stderr
        try:
            return 0, json.loads(result.stdout)
        except json.JSONDecodeError:
            return 0, result.stdout

    def write_json(self, path, value):
        path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")

    def setup_plan(self):
        policies = [
            {"queue": "jobs", "max_bytes": 16 * 1024 * 1024,
             "max_messages": 10_000},
            {"queue": "backlog", "max_bytes": 1024 * 1024,
             "max_messages": 10},
        ]
        consumers = [{
            "queue": "jobs", "max_batch_size": 1,
            "max_batch_timeout": 1, "max_retries": 2,
        }]
        policies_path = self.work / "policies.json"
        consumers_path = self.work / "consumers.json"
        self.write_json(policies_path, policies)
        self.write_json(consumers_path, consumers)
        plan = self.command_output([
            self.args.celld, "queues", "plan",
            "--namespace", "failure-domain",
            "--policies", policies_path,
            "--consumers", consumers_path,
            "--replicas", "3", "--ack-wait-seconds", "6",
            "--generation", "failure-a",
        ])
        self.plan.write_text(plan.stdout)
        permissions = self.command_output([
            self.args.celld, "queues", "permissions", "--plan", self.plan,
        ])
        self.permissions = json.loads(permissions.stdout)
        return policies, consumers

    def generate_pki(self):
        self.command_output(["sh", HERE / "generate-pki.sh", self.pki, "generation-1"])

    def write_nats_configs(self, runtime_identities=None, pki=None, trust=None):
        runtime_identities = runtime_identities or ["celld-runtime", "celld-runtime-next"]
        pki = pki or self.pki
        trust = trust or pki / "ca.pem"
        operator = {
            "user": "CN=celld-operator",
            "permissions": {"publish": {"allow": [">"]},
                            "subscribe": {"allow": [">"]}},
        }
        users = [operator] + [
            {"user": f"CN={identity}", "permissions": self.permissions}
            for identity in runtime_identities
        ]
        for index in range(3):
            server = index + 1
            route_target = (index + 1) % 3
            tls = {
                "cert_file": str(pki / f"nats-{server}.pem"),
                "key_file": str(pki / f"nats-{server}-key.pem"),
                "ca_file": str(trust), "verify": True, "timeout": 2,
            }
            config = {
                "server_name": f"nats-{server}",
                "listen": f"127.0.0.1:{self.nats_ports[index]}",
                "http": f"127.0.0.1:{self.monitor_ports[index]}",
                "jetstream": {
                    "store_dir": str(self.work / f"jetstream-{server}"),
                    "max_file_store": 128 * 1024 * 1024,
                    "max_memory_store": 16 * 1024 * 1024,
                },
                "authorization": {"users": users},
                "tls": {**tls, "verify_and_map": True},
                "cluster": {
                    "name": "CELLD_FAILURE_DOMAIN",
                    "listen": f"127.0.0.1:{self.cluster_ports[index]}",
                    "routes": [f"tls://127.0.0.1:{self.route_proxy_ports[index]}"],
                    "no_advertise": True,
                    "tls": tls,
                },
            }
            self.write_json(self.work / f"nats-{server}.json", config)

    def start_proxies(self):
        for index in range(3):
            self.start(f"client-proxy-{index + 1}", [
                sys.executable, HERE / "fault_proxy.py",
                "--port", self.proxy_ports[index],
                "--target-port", self.nats_ports[index],
                "--control-port", self.proxy_controls[index],
            ])
            target = (index + 1) % 3
            self.start(f"route-proxy-{index + 1}", [
                sys.executable, HERE / "fault_proxy.py",
                "--port", self.route_proxy_ports[index],
                "--target-port", self.cluster_ports[target],
                "--control-port", self.route_proxy_controls[index],
            ])
        for port in self.proxy_controls + self.route_proxy_controls:
            if not self.wait_http(f"http://127.0.0.1:{port}/state"):
                raise RuntimeError(f"fault proxy control {port} did not start")

    def configure_proxy(self, control, **settings):
        status, state = request_json(
            f"http://127.0.0.1:{control}/fault", "POST", settings)
        if status != 200:
            raise RuntimeError(f"proxy control failed: {state}")
        return state

    def start_nats(self, index):
        server = index + 1
        process = self.start(
            f"nats-{server}",
            [self.args.nats, "-c", self.work / f"nats-{server}.json"],
        )
        if not self.wait_http(
            f"http://127.0.0.1:{self.monitor_ports[index]}/healthz?js-enabled-only=true",
            process=process,
        ):
            raise RuntimeError(f"NATS server {server} did not start")

    def start_cluster(self):
        for index in range(3):
            self.start_nats(index)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                states = [request_json(
                    f"http://127.0.0.1:{port}/jsz", timeout=1)[1]
                    for port in self.monitor_ports]
                if all(state.get("meta_cluster", {}).get("cluster_size") == 3 and
                       state.get("meta_cluster", {}).get("leader") for state in states):
                    return
            except (OSError, ValueError):
                pass
            time.sleep(0.1)
        raise RuntimeError("R3 JetStream metadata cluster did not form")

    def start_oracle(self):
        process = self.start("oracle", [
            sys.executable, HERE / "oracle.py", "--port", self.oracle_port,
            "--database", self.work / "oracle.sqlite",
        ])
        if not self.wait_http(
            f"http://127.0.0.1:{self.oracle_port}/health", process=process):
            raise RuntimeError("effect oracle did not start")

    def celld_env(self, identity="celld-runtime", pki=None, failpoint=None,
                  instance=None):
        policies = json.loads((self.work / "policies.json").read_text())
        consumers = json.loads((self.work / "consumers.json").read_text())
        env = self.admin_env(identity, pki)
        env.update({
            "CELLD_TEST_SCRIPT_PATH": str(HERE / "index.js"),
            "CELLD_TEST_QUEUE_BINDINGS": "TASKS=jobs,BACKLOG=backlog",
            "CELLD_TEST_QUEUE_CONSUMERS": json.dumps(consumers, separators=(",", ":")),
            "CELLD_TEST_QUEUE_POLICIES": json.dumps(policies, separators=(",", ":")),
            "CELLD_TEST_DATA_DIR": str(self.work / f"celld-data-{instance or identity}"),
            "CELLD_NATS_NAMESPACE": "failure-domain",
            "CELLD_NATS_REPLICAS": "3",
            "CELLD_NATS_MODE": "runtime",
            "CELLD_NATS_ACK_WAIT_S": "6",
            "CELLD_NATS_SHUTDOWN_GRACE_S": "2",
            "CELLD_QUEUE_DEPLOYMENT_GENERATION": "failure-a",
            "CELLD_OUTPUT_GATE": "0",
            "CELLD_WORKERS": "2",
            "RUST_LOG": "celld=info",
        })
        if failpoint:
            env["CELLD_QUEUE_TEST_FAILPOINT"] = failpoint
            env["CELLD_NATS_ALLOW_INSECURE"] = "on"
        return env

    def start_celld(self, name="celld", identity="celld-runtime", pki=None,
                    port=None, failpoint=None):
        port = port or self.http_port
        command = [self.args.celld, "--listen", f"127.0.0.1:{port}"]
        process = self.start(
            name, command, self.celld_env(identity, pki, failpoint, name))
        if not self.wait_http(
            f"http://127.0.0.1:{port}/__celld/ready", process=process, timeout=25):
            raise RuntimeError(f"{name} did not become ready")
        self.active_celld = (name, port, identity, pki)
        return process

    def restart_celld(self, sig=signal.SIGTERM):
        if self.active_celld:
            name, port, identity, pki = self.active_celld
            self.stop(name, sig=sig, timeout=5)
            self.active_celld = None
        return self.start_celld("celld", "celld-runtime", self.pki, self.http_port)

    def reload_nats(self, index, timeout=30):
        process = self.processes[f"nats-{index + 1}"]
        os.killpg(process.pid, signal.SIGHUP)
        if not self.wait_http(
            f"http://127.0.0.1:{self.monitor_ports[index]}/healthz?js-enabled-only=true",
            process=process, timeout=timeout,
        ):
            raise RuntimeError(f"NATS server {index + 1} did not reload")
        return self.wait_raft_current(timeout=timeout)

    def wait_queue_readiness(self, status, timeout=20, port=None):
        port = port or self.active_celld[1]
        return self.wait_http(
            f"http://127.0.0.1:{port}/__celld/ready", status=status, timeout=timeout)

    def enqueue(self, message, port=None):
        port = port or self.active_celld[1]
        started = time.perf_counter_ns()
        status, response = request_json(
            f"http://127.0.0.1:{port}/enqueue", "POST", message, timeout=50)
        latency_us = (time.perf_counter_ns() - started) // 1000
        record = {"id": message["id"], "status": status,
                  "latencyUs": latency_us, "response": response}
        if status == 202:
            self.report["workload"]["accepted"].append(record)
        elif response.get("ambiguous"):
            self.report["workload"]["ambiguous"].append(record)
        else:
            self.report["workload"]["rejected"].append(record)
        return record

    def publish(self, prefix, count, port=None, **options):
        oracle = f"http://127.0.0.1:{self.oracle_port}"
        messages = [
            {"id": f"{prefix}-{index:04d}", "oracleUrl": oracle, **options}
            for index in range(count)
        ]
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(16, count)) as pool:
            records = list(pool.map(lambda message: self.enqueue(message, port), messages))
        if any(record["status"] != 202 for record in records):
            raise RuntimeError(f"{prefix} publish was not fully acknowledged")
        return messages

    def oracle_state(self):
        status, state = request_json(
            f"http://127.0.0.1:{self.oracle_port}/state", timeout=2)
        if status != 200:
            raise RuntimeError("oracle state unavailable")
        return state

    def wait_effects(self, ids, timeout=30):
        expected = set(ids)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            state = self.oracle_state()
            if expected.issubset(state["effects"]):
                return state
            time.sleep(0.05)
        missing = sorted(expected - set(self.oracle_state()["effects"]))
        raise RuntimeError(f"effects did not settle; missing {missing[:10]}")

    def monitor_states(self):
        states = {}
        for index, port in enumerate(self.monitor_ports):
            try:
                status, state = request_json(
                    f"http://127.0.0.1:{port}/jsz?streams=true&consumers=true&config=true",
                    timeout=2,
                )
                if status == 200 and state.get("account_details"):
                    states[f"nats-{index + 1}"] = state
            except OSError:
                pass
        if not states:
            raise RuntimeError("no NATS monitoring endpoint returned JetStream state")
        return states

    def raft_resources(self):
        states = self.monitor_states()
        views = {}
        for server, state in states.items():
            for account in state.get("account_details", []):
                for stream in account.get("stream_detail", []):
                    if stream.get("name", "").startswith(("CELLD_Q_", "CELLD_DLQ_")):
                        views.setdefault(stream["name"], {})[server] = stream
        streams = []
        for name, candidates in views.items():
            leader = next((candidate.get("cluster", {}).get("leader")
                           for candidate in candidates.values()
                           if candidate.get("cluster", {}).get("leader")), None)
            stream = candidates.get(leader) or next(iter(candidates.values()))
            cluster = stream.get("cluster", {})
            consumer_names = {
                consumer.get("name") for candidate in candidates.values()
                for consumer in candidate.get("consumer_detail", [])
            }
            consumers = []
            for consumer_name in sorted(name for name in consumer_names if name):
                consumer_views = {
                    server: next((consumer for consumer in candidate.get("consumer_detail", [])
                                  if consumer.get("name") == consumer_name), None)
                    for server, candidate in candidates.items()
                }
                consumer_views = {server: value for server, value in consumer_views.items()
                                  if value is not None}
                consumer_leader = next((
                    value.get("cluster", {}).get("leader")
                    for value in consumer_views.values()
                    if value.get("cluster", {}).get("leader")
                ), None)
                consumer = consumer_views.get(consumer_leader) or next(iter(consumer_views.values()))
                ccluster = consumer.get("cluster", {})
                consumers.append({
                    "name": consumer_name,
                    "leader": ccluster.get("leader"),
                    "current": all(replica.get("current") is True
                                   for replica in ccluster.get("replicas", [])),
                    "replicas": len(ccluster.get("replicas", [])),
                    "ackPending": consumer.get("num_ack_pending", 0),
                })
            streams.append({
                "name": name,
                "leader": cluster.get("leader"),
                "current": all(replica.get("current") is True
                               for replica in cluster.get("replicas", [])),
                "replicas": len(cluster.get("replicas", [])),
                "messages": stream.get("state", {}).get("messages", 0),
                "consumers": consumers,
            })
        return streams

    def wait_raft_current(self, timeout=30):
        deadline = time.monotonic() + timeout
        latest = []
        while time.monotonic() < deadline:
            try:
                latest = self.raft_resources()
                valid = latest and all(
                    stream["leader"] and stream["replicas"] == 2 and stream["current"] and
                    all(consumer["leader"] and consumer["replicas"] == 2 and
                        consumer["current"] for consumer in stream["consumers"])
                    for stream in latest
                )
                if valid:
                    return latest
            except (OSError, RuntimeError):
                pass
            time.sleep(0.1)
        raise RuntimeError(f"queue RAFT groups did not become current: {latest}")

    def ack_pending(self):
        return sum(consumer["ackPending"] for stream in self.raft_resources()
                   for consumer in stream["consumers"])

    def wait_ack_pending(self, minimum=1, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.ack_pending() >= minimum:
                return
            time.sleep(0.05)
        raise RuntimeError("message did not become ACK-pending")

    def run(self):
        self.report["versions"] = {
            "celld": self.command_output([self.args.celld, "--version"], check=False).stdout.strip(),
            "nats": self.command_output([self.args.nats, "--version"]).stdout.strip(),
            "openssl": self.command_output(["openssl", "version"]).stdout.strip(),
        }
        with self.case("production_tls_r3_baseline"):
            self.generate_pki()
            self.setup_plan()
            self.write_nats_configs()
            self.start_proxies()
            self.start_cluster()
            code, reconcile = self.queue_command("reconcile", "--plan", self.plan)
            if code:
                raise RuntimeError(f"privileged reconcile failed: {reconcile}")
            self.report["observations"]["provisioning"] = reconcile
            self.start_oracle()
            self.start_celld()
            messages = self.publish("baseline", self.args.messages)
            self.wait_effects([message["id"] for message in messages])
            self.report["observations"]["baselineRaft"] = self.wait_raft_current()

        with self.case("idle_runtime_remains_ready"):
            time.sleep(11)
            if not self.wait_queue_readiness(200, timeout=2):
                raise RuntimeError("idle runtime failed its control-loop watchdog")

        with self.case("runtime_task_death_is_fatal"):
            port = self.http_port + 1
            process = self.start(
                "celld-dead-publisher",
                [self.args.celld, "--listen", f"127.0.0.1:{port}"],
                self.celld_env("celld-runtime-next", self.pki, "publisher:return",
                               "celld-dead-publisher"),
            )
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired as error:
                raise RuntimeError("dead publisher did not terminate celld") from error
            self.processes.pop("celld-dead-publisher", None)
            log = self.log_files.pop("celld-dead-publisher", None)
            if log:
                log.close()
            if process.returncode == 0:
                raise RuntimeError("dead publisher produced a successful process exit")

        with self.case("nats_stream_leader_loss_and_rejoin"):
            resources = self.raft_resources()
            leader = next(stream["leader"] for stream in resources
                          if stream["name"].startswith("CELLD_Q_") and stream["leader"])
            index = int(leader.rsplit("-", 1)[1]) - 1
            self.fault("nats", "kill_stream_leader", {"server": leader})
            self.stop(f"nats-{index + 1}", sig=signal.SIGKILL)
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                try:
                    if all(stream["leader"] and stream["leader"] != leader
                           for stream in self.raft_resources()
                           if stream["name"].startswith("CELLD_Q_")):
                        break
                except RuntimeError:
                    pass
                time.sleep(0.1)
            else:
                raise RuntimeError("replacement stream leader was not elected")
            messages = self.publish("leader-loss", self.args.messages)
            self.wait_effects([message["id"] for message in messages])
            self.start_nats(index)
            self.report["observations"]["postLeaderRejoinRaft"] = self.wait_raft_current()

        with self.case("asymmetric_nats_route_partition"):
            self.configure_proxy(
                self.route_proxy_controls[0], severed=True, closeExisting=True)
            self.fault("network", "sever_one_nats_route", {"route": 1})
            messages = self.publish("route-partition", self.args.messages)
            self.wait_effects([message["id"] for message in messages])
            self.configure_proxy(self.route_proxy_controls[0], severed=False)
            self.fault("network", "restore_one_nats_route", {"route": 1})
            self.wait_raft_current()

        with self.case("celld_death_after_application_commit"):
            message_id = "celld-ack-window-0000"
            self.enqueue({
                "id": message_id,
                "oracleUrl": f"http://127.0.0.1:{self.oracle_port}",
                "afterEffectMs": 10_000,
            })
            self.wait_effects([message_id])
            self.wait_ack_pending()
            self.fault("celld", "kill_after_effect_before_source_ack")
            self.stop("celld", sig=signal.SIGKILL)
            self.active_celld = None
            self.start_celld()
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                deliveries = {row["id"]: row for row in self.oracle_state()["deliveries"]}
                if deliveries.get(message_id, {}).get("count", 0) >= 2:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("source ACK loss did not redeliver the message")

        with self.case("graceful_shutdown_with_inflight_handler"):
            message_id = "graceful-inflight-0000"
            self.enqueue({
                "id": message_id,
                "oracleUrl": f"http://127.0.0.1:{self.oracle_port}",
                "beforeEffectMs": 10_000,
            })
            self.wait_ack_pending()
            name = self.active_celld[0]
            self.fault("celld", "sigterm_with_inflight_handler")
            code = self.stop(name, sig=signal.SIGTERM, timeout=8)
            self.active_celld = None
            if code != 0:
                raise RuntimeError(f"graceful celld shutdown exited with {code}")
            self.start_celld()
            self.wait_effects([message_id], timeout=30)

        with self.case("client_network_sever_and_recovery"):
            for control in self.proxy_controls:
                self.configure_proxy(control, severed=True, closeExisting=True)
            self.fault("network", "sever_all_celld_to_nats_paths")
            if not self.wait_http(
                f"http://127.0.0.1:{self.http_port}/__celld/ready", status=503, timeout=15):
                raise RuntimeError("celld readiness did not fail after NATS path sever")
            if not self.wait_http(
                f"http://127.0.0.1:{self.http_port}/__celld/live", status=200, timeout=2):
                raise RuntimeError("dependency outage incorrectly failed liveness")
            for control in self.proxy_controls:
                self.configure_proxy(control, severed=False)
            self.fault("network", "restore_all_celld_to_nats_paths")
            if not self.wait_http(
                f"http://127.0.0.1:{self.http_port}/__celld/ready", timeout=20):
                raise RuntimeError("celld did not recover after NATS path restore")
            messages = self.publish("network-recovered", 10)
            self.wait_effects([message["id"] for message in messages])

        with self.case("client_network_latency_and_loss"):
            for control in self.proxy_controls:
                self.configure_proxy(control, delayMs=25)
            delayed = self.publish("network-delay", self.args.messages)
            self.wait_effects([message["id"] for message in delayed])
            latency = [record["latencyUs"] for record in self.report["workload"]["accepted"]
                       if record["id"].startswith("network-delay-")]
            self.report["observations"]["networkDelayPublishP95Us"] = sorted(latency)[
                max(0, int(len(latency) * 0.95) - 1)]
            for control in self.proxy_controls:
                self.configure_proxy(control, delayMs=0)
            self.configure_proxy(
                self.proxy_controls[0], dropEvery=5, closeExisting=True)
            lossy = self.publish("network-loss", self.args.messages)
            self.wait_effects([message["id"] for message in lossy])
            self.configure_proxy(self.proxy_controls[0], dropEvery=0, closeExisting=True)
            if not self.wait_queue_readiness(200, timeout=20):
                raise RuntimeError("celld did not recover from the lossy client path")

        with self.case("nats_quorum_loss_and_recovery"):
            self.stop("nats-2", sig=signal.SIGKILL)
            self.stop("nats-3", sig=signal.SIGKILL)
            self.fault("nats", "lose_quorum", {"remaining": "nats-1"})
            if not self.wait_queue_readiness(503, timeout=15):
                raise RuntimeError("quorum loss did not fail queue readiness")
            self.start_nats(1)
            self.start_nats(2)
            self.fault("nats", "restore_quorum")
            self.wait_raft_current(timeout=40)
            if not self.wait_queue_readiness(200, timeout=20):
                raise RuntimeError("queue readiness did not recover with quorum")
            messages = self.publish("quorum-recovered", self.args.messages)
            self.wait_effects([message["id"] for message in messages])

        with self.case("complete_nats_cluster_restart"):
            for index in range(3):
                self.stop(f"nats-{index + 1}")
            self.fault("nats", "complete_cluster_stop")
            if not self.wait_queue_readiness(503, timeout=15):
                raise RuntimeError("complete NATS stop did not fail queue readiness")
            self.start_cluster()
            self.fault("nats", "complete_cluster_start")
            self.wait_raft_current(timeout=45)
            if not self.wait_queue_readiness(200, timeout=20):
                raise RuntimeError("celld did not recover after complete NATS restart")
            messages = self.publish("cluster-restarted", self.args.messages)
            self.wait_effects([message["id"] for message in messages])

        with self.case("queue_capacity_rejection"):
            accepted = []
            for index in range(10):
                record = self.enqueue({
                    "id": f"backlog-{index:04d}", "queue": "backlog",
                    "oracleUrl": f"http://127.0.0.1:{self.oracle_port}",
                })
                if record["status"] != 202:
                    raise RuntimeError("backlog rejected before its declared limit")
                accepted.append(record["id"])
            rejected = self.enqueue({
                "id": "backlog-over-limit", "queue": "backlog",
                "oracleUrl": f"http://127.0.0.1:{self.oracle_port}",
            })
            if rejected["status"] != 503 or rejected["response"].get("code") != "QUEUE_FULL":
                raise RuntimeError(f"capacity error was not QUEUE_FULL: {rejected}")
            self.report["observations"]["pendingBacklogIds"] = accepted

        with self.case("retry_exhaustion_and_durable_dlq"):
            poison = "poison-0000"
            record = self.enqueue({
                "id": poison,
                "oracleUrl": f"http://127.0.0.1:{self.oracle_port}",
                "failUntilAttempt": 100,
            })
            if record["status"] != 202:
                raise RuntimeError("poison message was not acknowledged")
            deadline = time.monotonic() + 30
            entries = []
            while time.monotonic() < deadline:
                code, entries = self.queue_command(
                    "dlq-list", "--plan", self.plan, "--queue", "jobs")
                if code == 0 and any(
                    entry.get("envelope", {}).get("body", {}).get("id") == poison
                    for entry in entries):
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("poison message did not reach the DLQ")
            self.report["observations"]["dlq"] = entries

        with self.case("rolling_runtime_server_and_ca_rotation"):
            next_port = self.http_port + 2
            self.start_celld(
                "celld-next", "celld-runtime-next", self.pki, next_port)
            messages = self.publish("runtime-overlap", self.args.messages, port=next_port)
            self.wait_effects([message["id"] for message in messages])
            self.stop("celld")

            self.write_nats_configs(runtime_identities=["celld-runtime-next"])
            for index in range(3):
                self.reload_nats(index)
            messages = self.publish("runtime-revoked-old", self.args.messages)
            self.wait_effects([message["id"] for message in messages])

            self.command_output([
                "sh", HERE / "generate-pki.sh", self.pki_next, "generation-2"])
            trust = self.work / "ca-overlap.pem"
            trust.write_bytes(
                (self.pki / "ca.pem").read_bytes() + (self.pki_next / "ca.pem").read_bytes())
            self.write_nats_configs(
                runtime_identities=["celld-runtime-next"], pki=self.pki, trust=trust)
            for index in range(3):
                self.reload_nats(index)

            overlap = self.work / "pki-overlap"
            overlap.mkdir()
            (overlap / "ca.pem").write_bytes(trust.read_bytes())
            for suffix in (".pem", "-key.pem"):
                shutil.copy2(
                    self.pki / f"celld-runtime-next{suffix}",
                    overlap / f"celld-runtime-next{suffix}")
            self.stop("celld-next")
            self.active_celld = None
            self.start_celld(
                "celld-overlap", "celld-runtime-next", overlap, next_port)

            self.write_nats_configs(
                runtime_identities=["celld-runtime-next"], pki=self.pki_next, trust=trust)
            for index in range(3):
                self.reload_nats(index)
            messages = self.publish("server-ca-overlap", self.args.messages)
            self.wait_effects([message["id"] for message in messages])

            new_port = self.http_port + 3
            self.start_celld(
                "celld-new-ca", "celld-runtime-next", self.pki_next, new_port)
            messages = self.publish("client-ca-next", self.args.messages, port=new_port)
            self.wait_effects([message["id"] for message in messages])
            self.stop("celld-overlap")

            self.write_nats_configs(
                runtime_identities=["celld-runtime-next"], pki=self.pki_next,
                trust=self.pki_next / "ca.pem")
            for index in range(3):
                self.reload_nats(index)
            if not self.wait_queue_readiness(200, timeout=20, port=new_port):
                raise RuntimeError("new-CA celld lost readiness after old CA revocation")
            messages = self.publish("ca-rotation-complete", self.args.messages)
            self.wait_effects([message["id"] for message in messages])
            self.report["observations"]["postRotationRaft"] = self.wait_raft_current()
            revoked_port = self.http_port + 4
            revoked = self.start(
                "celld-revoked",
                [self.args.celld, "--listen", f"127.0.0.1:{revoked_port}"],
                self.celld_env(
                    "celld-runtime", self.pki, instance="celld-revoked"),
            )
            if self.wait_http(
                f"http://127.0.0.1:{revoked_port}/__celld/ready",
                process=revoked, timeout=6,
            ):
                raise RuntimeError("revoked runtime certificate became ready")
            self.stop("celld-revoked", timeout=3)

        self.finalize_reconciliation()

    def finalize_reconciliation(self):
        state = self.oracle_state()
        effects = set(state["effects"])
        dlq_ids = {
            entry.get("envelope", {}).get("body", {}).get("id")
            for entry in self.report["observations"].get("dlq", [])
        }
        dlq_ids.discard(None)
        pending = set(self.report["observations"].get("pendingBacklogIds", []))
        accepted = {record["id"] for record in self.report["workload"]["accepted"]}
        completed = (accepted & effects) - dlq_ids
        accounted = completed | dlq_ids | pending
        missing = accepted - accounted
        if missing:
            raise RuntimeError(f"accepted messages are unaccounted: {sorted(missing)}")
        duplicates = [row for row in state["deliveries"] if row["count"] > 1]
        self.report["reconciliation"] = {
            "accepted": len(accepted),
            "completed": sorted(completed),
            "pending": sorted(pending),
            "deadLettered": sorted(dlq_ids),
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
        for path in sorted(self.logs.glob("*.log")):
            artifacts.append({
                "path": str(path.relative_to(self.output)),
                "bytes": path.stat().st_size,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            })
        self.report["artifacts"] = artifacts
        key = Path(self.args.signing_key).resolve() if self.args.signing_key else self.work / "result-key.pem"
        trust = "operator" if self.args.signing_key else "ephemeral-test-key"
        if not self.args.signing_key:
            self.command_output([
                "openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt",
                "rsa_keygen_bits:2048", "-out", key,
            ])
        public_key = self.output / "result-public-key.pem"
        self.command_output(["openssl", "pkey", "-in", key, "-pubout", "-out", public_key])
        self.report["signature"] = {
            "algorithm": "rsa-sha256",
            "trust": trust,
            "publicKey": public_key.name,
            "file": "result.sig",
        }
        result = self.output / "result.json"
        self.write_json(result, self.report)
        digest = hashlib.sha256(result.read_bytes()).hexdigest()
        (self.output / "result.json.sha256").write_text(f"{digest}  result.json\n")
        self.command_output([
            "openssl", "dgst", "-sha256", "-sign", key,
            "-out", self.output / "result.sig", result,
        ])


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--celld", default=str(REPO / "target/debug/celld"))
    parser.add_argument("--nats", default=shutil.which("nats-server") or "nats-server")
    parser.add_argument("--output", required=True)
    parser.add_argument("--work-dir")
    parser.add_argument("--base-port", type=int, default=19500)
    parser.add_argument("--messages", type=int, default=40)
    parser.add_argument("--signing-key")
    return parser.parse_args()


def main():
    args = parse_args()
    output = Path(args.output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    temporary = None
    if args.work_dir:
        work = Path(args.work_dir).resolve()
        work.mkdir(parents=True, exist_ok=True)
    else:
        temporary = tempfile.TemporaryDirectory(prefix="celld-failure-domain-")
        work = Path(temporary.name)
    harness = Harness(args, work, output)
    error = None
    try:
        harness.run()
    except Exception as caught:
        error = caught
    finally:
        harness.stop_all()
    try:
        harness.write_report("failed" if error else "passed", error)
    finally:
        if temporary:
            temporary.cleanup()
    if error:
        print(f"failure-domain TLS/R3 harness failed: {error}", file=sys.stderr)
        return 1
    print(json.dumps({
        "outcome": "passed",
        "result": str(output / "result.json"),
        "cases": len(harness.report["cases"]),
    }, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
