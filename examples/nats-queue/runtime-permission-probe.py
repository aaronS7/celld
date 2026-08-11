#!/usr/bin/env python3
"""Prove runtime control/lifecycle reads and ACK access without write authority."""

import argparse
import itertools
import json
import socket
import time


INBOX_IDS = itertools.count(1)


def read_line(sock, buffered):
    while b"\r\n" not in buffered[0]:
        chunk = sock.recv(65536)
        if not chunk:
            raise RuntimeError("NATS closed the connection")
        buffered[0] += chunk
    line, buffered[0] = buffered[0].split(b"\r\n", 1)
    return line


def read_payload(sock, buffered, size):
    while len(buffered[0]) < size + 2:
        chunk = sock.recv(65536)
        if not chunk:
            raise RuntimeError("NATS closed the connection inside a message")
        buffered[0] += chunk
    payload = buffered[0][:size]
    if buffered[0][size : size + 2] != b"\r\n":
        raise RuntimeError("NATS message had no trailing CRLF")
    buffered[0] = buffered[0][size + 2 :]
    return payload


def read_frame(sock, buffered):
    line = read_line(sock, buffered)
    if line.startswith(b"MSG "):
        fields = line.split()
        payload = read_payload(sock, buffered, int(fields[-1]))
        return "message", fields[1], b"", payload
    if line.startswith(b"HMSG "):
        fields = line.split()
        header_bytes = int(fields[-2])
        total_bytes = int(fields[-1])
        data = read_payload(sock, buffered, total_bytes)
        return "message", fields[1], data[:header_bytes], data[header_bytes:]
    if line.startswith(b"-ERR"):
        return "error", b"", b"", line
    if line == b"PONG":
        return "pong", b"", b"", b""
    return "other", b"", b"", line


def connect_nats(host, port, user, password):
    sock = socket.create_connection((host, port), timeout=2)
    sock.settimeout(2)
    buffered = [b""]
    info = read_line(sock, buffered)
    if not info.startswith(b"INFO "):
        raise RuntimeError(f"expected NATS INFO, got {info!r}")
    connect = json.dumps(
        {"verbose": False, "pedantic": True, "user": user, "pass": password}
    ).encode()
    sock.sendall(b"CONNECT " + connect + b"\r\nPING\r\n")
    while True:
        kind, _, _, detail = read_frame(sock, buffered)
        if kind == "pong":
            return sock, buffered
        if kind == "error":
            sock.close()
            raise RuntimeError(f"NATS rejected credentials for {user}: {detail!r}")


def request(connection, subject, payload=b""):
    sock, buffered = connection
    request_id = next(INBOX_IDS)
    inbox = f"_INBOX.celld_permission_probe.{request_id}".encode()
    sid = str(request_id).encode()
    body = payload if isinstance(payload, bytes) else json.dumps(
        payload, separators=(",", ":")
    ).encode()
    command = (
        b"SUB "
        + inbox
        + b" "
        + sid
        + b"\r\nUNSUB "
        + sid
        + b" 1\r\nPUB "
        + subject.encode()
        + b" "
        + inbox
        + b" "
        + str(len(body)).encode()
        + b"\r\n"
        + body
        + b"\r\n"
    )
    sock.sendall(command)
    while True:
        kind, response_subject, headers, response = read_frame(sock, buffered)
        if kind == "message" and response_subject == inbox:
            return headers, response
        if kind == "error":
            raise PermissionError(response.decode(errors="replace"))


def management_denied(host, port, user, password, subject, payload):
    sock, buffered = connect_nats(host, port, user, password)
    try:
        try:
            headers, response = request((sock, buffered), subject, payload)
        except PermissionError as error:
            if "Permissions Violation" in str(error):
                return
            raise
        if b" 403 " in headers:
            return
        decoded = json.loads(response or b"{}")
        if decoded.get("error", {}).get("code") == 403:
            return
        raise RuntimeError(f"management request {subject} was authorized: {decoded}")
    finally:
        sock.close()


def assert_pub_ack(headers, payload, subject):
    if b" 4" in headers or b" 5" in headers:
        raise RuntimeError(f"JetStream rejected {subject}: {headers!r} {payload!r}")
    response = json.loads(payload)
    if response.get("error") or not response.get("stream"):
        raise RuntimeError(f"JetStream did not persist {subject}: {response}")


def wait_for_direct_get(connection, subject, expected, timeout_seconds=5):
    """Wait for an allow-direct read on a local R3 replica to catch up."""
    deadline = time.monotonic() + timeout_seconds
    observed = b""
    while True:
        _, observed = request(connection, subject)
        if observed == expected:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(
                "runtime acknowledgement was not durably observable: "
                f"expected {expected!r}, observed {observed!r}"
            )
        time.sleep(0.05)


def assert_missing_direct_get(connection, subject, actor):
    headers, payload = request(connection, subject)
    missing = b" 404 " in headers or (not headers and not payload)
    if not missing:
        raise RuntimeError(
            f"{actor} exact direct-get unexpectedly found a hibernation operation: "
            f"{headers!r} {payload!r}"
        )


def is_sha256(value):
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def validate_lifecycle_record(record, args, namespace_digest, resource):
    policy = record.get("policy")
    activity = record.get("last_activity")
    generation = record.get("generation")
    if (
        record.get("schema_version") != 1
        or record.get("namespace_digest") != namespace_digest
        or record.get("logical_queue") != "jobs"
        or record.get("physical_queue") != resource
        or record.get("state") != "active"
        or type(generation) is not int
        or generation < 1
        or not isinstance(record.get("plan_generation"), str)
        or not isinstance(policy, dict)
        or set(policy)
        != {
            "idle_after_seconds",
            "observation_window_seconds",
            "stable_observations",
            "archive_enabled",
            "archive_after_seconds",
        }
        or type(policy.get("idle_after_seconds")) is not int
        or policy["idle_after_seconds"] < 60
        or type(policy.get("observation_window_seconds")) is not int
        or not 1 <= policy["observation_window_seconds"] <= 86400
        or type(policy.get("stable_observations")) is not int
        or not 2 <= policy["stable_observations"] <= 100
        or type(policy.get("archive_enabled")) is not bool
        or type(policy.get("archive_after_seconds")) is not int
        or policy["archive_after_seconds"] < policy["idle_after_seconds"]
        or not isinstance(activity, dict)
        or type(activity.get("plan_change_at_ms")) is not int
        or activity["plan_change_at_ms"] < 1
        or any(
            type(activity[field]) is not int or activity[field] < 1
            for field in ("ingress_at_ms", "settlement_at_ms", "redelivery_at_ms")
            if field in activity
        )
        or record.get("operation_lease") is not None
        or not is_sha256(record.get("config_digest"))
        or record.get("archive") is not None
        or record.get("repair") is not None
        or type(record.get("updated_at_ms")) is not int
        or record["updated_at_ms"] < activity["plan_change_at_ms"]
        or not is_sha256(record.get("payload_digest"))
    ):
        raise RuntimeError(f"runtime direct-get returned an invalid lifecycle record: {record}")
    if (
        args.expected_plan_generation is not None
        and record["plan_generation"] != args.expected_plan_generation
    ):
        raise RuntimeError(
            "lifecycle plan generation mismatch: "
            f"expected {args.expected_plan_generation!r}, "
            f"got {record['plan_generation']!r}"
        )
    if (
        args.expected_lifecycle_generation is not None
        and generation != args.expected_lifecycle_generation
    ):
        raise RuntimeError(
            "lifecycle generation mismatch: "
            f"expected {args.expected_lifecycle_generation}, got {generation}"
        )
    if (
        args.expected_lifecycle_idle_after_seconds is not None
        and policy["idle_after_seconds"]
        != args.expected_lifecycle_idle_after_seconds
    ):
        raise RuntimeError(
            "lifecycle idle threshold mismatch: "
            f"expected {args.expected_lifecycle_idle_after_seconds}, "
            f"got {policy['idle_after_seconds']}"
        )


def control_observation_and_ack(args):
    bucket = args.control_bucket
    resource = args.control_resource
    stream = f"KV_{bucket}"
    control_subject = f"$KV.{bucket}.control.{resource}"
    ack_subject = f"$KV.{bucket}.ack.{resource}.node_probe.session_probe"
    member_subject = f"$KV.{bucket}.member.{resource}.node_probe.session_probe"
    lifecycle_subject = f"$KV.{bucket}.lifecycle.{resource}"
    lifecycle_operation_subject = f"{lifecycle_subject}.operation"
    control_get = f"$JS.API.DIRECT.GET.{stream}.{control_subject}"
    ack_get = f"$JS.API.DIRECT.GET.{stream}.{ack_subject}"
    lifecycle_get = f"$JS.API.DIRECT.GET.{stream}.{lifecycle_subject}"
    lifecycle_operation_get = (
        f"$JS.API.DIRECT.GET.{stream}.{lifecycle_operation_subject}"
    )
    runtime = connect_nats(args.host, args.port, args.user, args.password)
    provisioner = connect_nats(
        args.host,
        args.port,
        args.provisioner_user,
        args.provisioner_password,
    )
    try:
        runtime[0].sendall(f"SUB {control_subject} 91\r\nPING\r\n".encode())
        while True:
            kind, _, _, detail = read_frame(*runtime)
            if kind == "pong":
                break
            if kind == "error":
                raise RuntimeError(f"runtime control watch was denied: {detail!r}")

        _, current = request(runtime, control_get)
        control = json.loads(current)
        if (
            control.get("schema_version") != 1
            or control.get("physical_queue") != resource
            or not isinstance(control.get("logical_queue"), str)
            or not isinstance(control.get("namespace_digest"), str)
            or len(control["namespace_digest"]) != 64
            or not isinstance(control.get("control_epoch"), int)
            or control["control_epoch"] < 0
            or not isinstance(control.get("authority_enabled"), bool)
            or not isinstance(control.get("compatibility_projection"), bool)
            or not isinstance(control.get("desired"), dict)
            or not isinstance(control.get("participants"), list)
            or not control.get("payload_digest")
        ):
            raise RuntimeError(
                f"runtime direct-get returned an invalid control record: {control}"
            )

        _, lifecycle_bytes = request(runtime, lifecycle_get)
        lifecycle = json.loads(lifecycle_bytes)
        validate_lifecycle_record(
            lifecycle, args, control["namespace_digest"], resource
        )
        _, privileged_lifecycle_bytes = request(provisioner, lifecycle_get)
        if privileged_lifecycle_bytes != lifecycle_bytes:
            raise RuntimeError(
                "runtime and provisioner direct-get observed different lifecycle records"
            )
        assert_missing_direct_get(
            runtime, lifecycle_operation_get, "runtime credential"
        )
        assert_missing_direct_get(
            provisioner, lifecycle_operation_get, "provisioner credential"
        )

        ack_payload = json.dumps(
            {
                "epoch": 7,
                "control_revision": 1,
                "publisher_accepted": 11,
                "publisher_settled": 11,
                "signature": "probe",
            },
            separators=(",", ":"),
        ).encode()
        headers, payload = request(runtime, ack_subject, ack_payload)
        assert_pub_ack(headers, payload, ack_subject)
        wait_for_direct_get(provisioner, ack_get, ack_payload)

        member_payload = b'{"session":"session_probe","signature":"probe"}'
        headers, payload = request(runtime, member_subject, member_payload)
        assert_pub_ack(headers, payload, member_subject)

        management_denied(
            args.host,
            args.port,
            args.user,
            args.password,
            control_subject,
            {"epoch": 8, "revision": "forbidden"},
        )
        forbidden_lifecycle = dict(lifecycle)
        forbidden_lifecycle["generation"] += 1
        forbidden_lifecycle["state"] = "hibernated"
        management_denied(
            args.host,
            args.port,
            args.user,
            args.password,
            lifecycle_subject,
            forbidden_lifecycle,
        )
        management_denied(
            args.host,
            args.port,
            args.user,
            args.password,
            lifecycle_operation_subject,
            {"operation_id": "forbidden"},
        )
        _, lifecycle_after_denial = request(provisioner, lifecycle_get)
        if lifecycle_after_denial != lifecycle_bytes:
            raise RuntimeError("denied runtime lifecycle mutation changed durable state")
        assert_missing_direct_get(
            provisioner,
            lifecycle_operation_get,
            "provisioner credential after denied runtime write",
        )
        if args.install_invalid_lifecycle_fixture:
            invalid_fixture = json.dumps(
                {
                    "schema_version": 1,
                    "state": "active",
                    "generation": lifecycle["generation"],
                },
                separators=(",", ":"),
            ).encode()
            headers, payload = request(
                provisioner, lifecycle_subject, invalid_fixture
            )
            assert_pub_ack(headers, payload, lifecycle_subject)
            _, installed_fixture = request(provisioner, lifecycle_get)
            if installed_fixture != invalid_fixture:
                raise RuntimeError("invalid lifecycle test fixture was not persisted")
    finally:
        runtime[0].close()
        provisioner[0].close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password", required=True)
    parser.add_argument("--provisioner-user")
    parser.add_argument("--provisioner-password")
    parser.add_argument("--control-bucket")
    parser.add_argument("--control-resource")
    parser.add_argument("--expected-plan-generation")
    parser.add_argument("--expected-lifecycle-generation", type=int)
    parser.add_argument("--expected-lifecycle-idle-after-seconds", type=int)
    parser.add_argument("--install-invalid-lifecycle-fixture", action="store_true")
    parser.add_argument("--confirm-fixture-overwrite", action="store_true")
    args = parser.parse_args()
    control_arguments = [
        args.provisioner_user,
        args.provisioner_password,
        args.control_bucket,
        args.control_resource,
    ]
    if any(control_arguments) and not all(control_arguments):
        parser.error("all provisioner/control arguments must be supplied together")
    lifecycle_expectations = [
        args.expected_plan_generation,
        args.expected_lifecycle_generation,
        args.expected_lifecycle_idle_after_seconds,
    ]
    if any(value is not None for value in lifecycle_expectations) and not all(
        control_arguments
    ):
        parser.error("lifecycle expectations require provisioner/control arguments")
    if (
        args.install_invalid_lifecycle_fixture
        != args.confirm_fixture_overwrite
    ):
        parser.error(
            "invalid lifecycle fixture installation requires both explicit fixture flags"
        )
    if args.install_invalid_lifecycle_fixture and not all(control_arguments):
        parser.error("invalid lifecycle fixture installation requires provisioner arguments")
    if all(control_arguments):
        control_observation_and_ack(args)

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
    if args.install_invalid_lifecycle_fixture:
        print(
            "Runtime ACL checks passed; provisioner installed the explicitly confirmed invalid lifecycle test fixture."
        )
    elif all(control_arguments):
        print(
            "Runtime credential read a valid lifecycle record, persisted ACKs, and was denied lifecycle/management writes."
        )
    else:
        print("Runtime credential management requests were denied.")


if __name__ == "__main__":
    main()
