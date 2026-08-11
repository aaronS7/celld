#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
nats_bin=${NATS_SERVER_BIN:-nats-server}
minio_bin=${MINIO_BIN:-minio}
mc_bin=${MC_BIN:-mc}
replicas=${CELLD_DQC_REPLICAS:-1}
offset=${CELLD_DQC_PORT_OFFSET:-0}
test_dir=$(mktemp -d)
nats_port=$((15822 + offset))
nats_monitor_port=$((19822 + offset))
nats_cluster_port=$((17822 + offset))
base_http_port=$((20287 + offset))
minio_port=$((20000 + offset))
minio_console_port=$((20001 + offset))
s3_proxy_port=$((20002 + offset))
s3_proxy_control_port=$((20003 + offset))
lease_ttl_ms=${CELLD_DQC_LEASE_TTL_MS:-4000}
bucket=celld-dqc-r$replicas
admin_user=provisioner
admin_password=provision-secret
old_user=runtime-old
old_password=runtime-old-secret
new_user=runtime-new
new_password=runtime-new-secret
minio_user=cellddqc
minio_password=celld-dqc-secret
nats_pid_1=
nats_pid_2=
nats_pid_3=
minio_pid=
s3_proxy_pid=
runtime_a_pid=
runtime_b_pid=
runtime_c_pid=
runtime_d_pid=
lifecycle_controller_pid=
runtime_generation=0
controller_generation=0
nats_urls=
admin_urls=
publisher_gate=$test_dir/publisher-release
consumer_gate=$test_dir/consumer-release

cleanup() {
  for pid in "$runtime_a_pid" "$runtime_b_pid" "$runtime_c_pid" "$runtime_d_pid" "$lifecycle_controller_pid" \
    "$s3_proxy_pid" "$nats_pid_1" "$nats_pid_2" "$nats_pid_3" "$minio_pid"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done
  for attempt in $(seq 1 100); do
    alive=false
    for pid in "$runtime_a_pid" "$runtime_b_pid" "$runtime_c_pid" "$runtime_d_pid" "$lifecycle_controller_pid" \
      "$s3_proxy_pid" "$nats_pid_1" "$nats_pid_2" "$nats_pid_3" "$minio_pid"; do
      if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then alive=true; fi
    done
    [ "$alive" = false ] && break
    sleep 0.05
  done
  for pid in "$runtime_a_pid" "$runtime_b_pid" "$runtime_c_pid" "$runtime_d_pid" "$lifecycle_controller_pid" \
    "$s3_proxy_pid" "$nats_pid_1" "$nats_pid_2" "$nats_pid_3" "$minio_pid"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null || true
    fi
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  if [ "${CELLD_KEEP_TEST_DIR:-0}" = 1 ]; then
    echo "Preserved distributed-control test directory: $test_dir" >&2
  else
    rm -rf -- "$test_dir"
  fi
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  for log in "$test_dir"/*.log "$test_dir"/*.err; do
    [ -f "$log" ] && {
      echo "--- $log" >&2
      sed -n '1,260p' "$log" >&2
    } || true
  done
  exit 1
}

evidence() {
  printf 'PASS R%s %s\n' "$replicas" "$1"
}

require_file() {
  path=$1
  pid=$2
  label=$3
  for attempt in $(seq 1 600); do
    [ -f "$path" ] && return 0
    kill -0 "$pid" 2>/dev/null || fail "$label stopped before reaching its seam"
    sleep 0.05
  done
  fail "$label did not reach its seam"
}

credential_urls() {
  user=$1
  password=$2
  urls=
  for index in $(seq 1 "$replicas"); do
    [ -n "$urls" ] && urls=$urls,
    urls=${urls}nats://$user:$password@127.0.0.1:$((nats_port + index - 1))
  done
  printf '%s' "$urls"
}

write_nats_config() {
  index=$1
  include_old=$2
  client_port=$((nats_port + index - 1))
  monitor_port=$((nats_monitor_port + index - 1))
  route_port=$((nats_cluster_port + index - 1))
  users=$(jq -nc \
    --slurpfile permissions "$test_dir/permissions.json" \
    --argjson includeOld "$include_old" \
    --arg adminUser "$admin_user" --arg adminPassword "$admin_password" \
    --arg oldUser "$old_user" --arg oldPassword "$old_password" \
    --arg newUser "$new_user" --arg newPassword "$new_password" '
      [{user:$adminUser,password:$adminPassword,
        permissions:{publish:{allow:[">"]},subscribe:{allow:[">"]}}}] +
      (if $includeOld then
        [{user:$oldUser,password:$oldPassword,permissions:$permissions[0]}]
       else [] end) +
      [{user:$newUser,password:$newPassword,permissions:$permissions[0]}]')
  routes=$(jq -nc --argjson replicas "$replicas" --argjson index "$index" \
    --argjson base "$nats_cluster_port" '
      if $replicas == 1 then [] else
        [range(1;4) | select(. != $index) |
          "nats://dqc-route:dqc-route-secret@127.0.0.1:" + (($base + . - 1) | tostring)]
      end')
  jq -n \
    --arg server "nats-$index" \
    --arg listen "127.0.0.1:$client_port" \
    --arg http "127.0.0.1:$monitor_port" \
    --arg store "$test_dir/jetstream-$index" \
    --arg clusterListen "127.0.0.1:$route_port" \
    --argjson replicas "$replicas" --argjson users "$users" --argjson routes "$routes" '
      {server_name:$server,listen:$listen,http:$http,
       jetstream:{store_dir:$store},authorization:{users:$users}} +
      (if $replicas == 3 then
        {cluster:{name:"CELLD_DISTRIBUTED_QUEUE_CONTROL",listen:$clusterListen,
          authorization:{user:"dqc-route",password:"dqc-route-secret"},routes:$routes}}
       else {} end)' >"$test_dir/nats-$index.json"
}

prepare_nats_configs() {
  include_old=$1
  for index in $(seq 1 "$replicas"); do
    write_nats_config "$index" "$include_old"
  done
}

start_nats_node() {
  index=$1
  : >"$test_dir/nats-$index.log"
  "$nats_bin" -c "$test_dir/nats-$index.json" \
    >"$test_dir/nats-$index.log" 2>&1 &
  started_pid=$!
  case "$index" in
    1) nats_pid_1=$started_pid ;;
    2) nats_pid_2=$started_pid ;;
    3) nats_pid_3=$started_pid ;;
  esac
}

wait_nats_cluster() {
  for index in $(seq 1 "$replicas"); do
    log=$test_dir/nats-$index.log
    for attempt in $(seq 1 400); do
      grep -q "Server is ready" "$log" 2>/dev/null && break
      sleep 0.05
    done
    grep -q "Server is ready" "$log" || return 1
  done
  if [ "$replicas" -eq 3 ]; then
    for index in 1 2 3; do
      monitor=$((nats_monitor_port + index - 1))
      ready=false
      for attempt in $(seq 1 600); do
        state=$(curl -fsS "http://127.0.0.1:$monitor/jsz" 2>/dev/null || true)
        ready=$(printf '%s' "$state" | jq -r '
          (.meta_cluster.cluster_size == 3) and
          ((.meta_cluster.leader // "") != "")' 2>/dev/null || true)
        [ "$ready" = true ] && break
        sleep 0.05
      done
      [ "$ready" = true ] || return 1
    done
  fi
}

wait_r3_resources() {
  [ "$replicas" -eq 1 ] && return 0
  for attempt in $(seq 1 1200); do
    samples=
    separator=
    for index in 1 2 3; do
      state=$(curl -fsS \
        "http://127.0.0.1:$((nats_monitor_port + index - 1))/jsz?streams=true&consumers=true&config=true" \
        2>/dev/null || true)
      sample=$(printf '%s' "$state" |
        jq -c --arg server "nats-$index" '{server:$server,state:.}' \
          2>/dev/null || true)
      if [ -n "$sample" ]; then
        samples=$samples$separator$sample
        separator=,
      fi
    done
    ready=$(printf '[%s]\n' "$samples" | jq -r '
      [.[] as $sample |
        $sample.state.account_details[].stream_detail[]? |
        select(.name | startswith("CELLD_Q_") or startswith("CELLD_DLQ_") or
          startswith("KV_CELLD_Q_ADMIN_")) |
        {server:$sample.server,detail:.}] as $stream_views |
      [.[] as $sample |
        $sample.state.account_details[].stream_detail[]?.consumer_detail[]? |
        {server:$sample.server,detail:.}] as $consumer_views |
      ($stream_views | map(.detail.name) | unique) as $stream_names |
      ($consumer_views | map(.detail.name) | unique) as $consumer_names |
      (($stream_names | length) == 3) and
      all($stream_names[]; . as $name |
        any($stream_views[];
          .detail.name == $name and
          .server == (.detail.cluster.leader // "") and
          (((.detail.cluster.replicas // []) | length) == 2) and
          all(.detail.cluster.replicas[]?;
            .current == true and .offline != true))) and
      (($consumer_names | length) == 1) and
      all($consumer_names[]; . as $name |
        any($consumer_views[];
          .detail.name == $name and
          .server == (.detail.cluster.leader // "") and
          (((.detail.cluster.replicas // []) | length) == 2) and
          all(.detail.cluster.replicas[]?;
            .current == true and .offline != true)))' \
      2>/dev/null || true)
    [ "$ready" = true ] && return 0
    sleep 0.05
  done
  return 1
}

admin_cmd() {
  AWS_ACCESS_KEY_ID=$minio_user \
  AWS_SECRET_ACCESS_KEY=$minio_password \
  AWS_REGION=us-east-1 \
  S3_ENDPOINT="http://127.0.0.1:$minio_port" \
  CELLD_TEST_BUCKET=$bucket \
  CELLD_NATS_URLS="$admin_urls" \
  CELLD_NATS_ALLOW_INSECURE=on \
  RUST_LOG=celld=warn \
    "$celld_bin" queues "$@" --development
}

admin_cmd_fail_after_hibernation_phase() {
  phase=$1
  shift
  AWS_ACCESS_KEY_ID=$minio_user \
  AWS_SECRET_ACCESS_KEY=$minio_password \
  AWS_REGION=us-east-1 \
  S3_ENDPOINT="http://127.0.0.1:$minio_port" \
  CELLD_TEST_BUCKET=$bucket \
  CELLD_NATS_URLS="$admin_urls" \
  CELLD_NATS_ALLOW_INSECURE=on \
  CELLD_QUEUE_TEST_FAIL_AFTER_HIBERNATION_PHASE=$phase \
  RUST_LOG=celld=warn \
    "$celld_bin" queues "$@" --development
}

publish_raw_nats() {
  subject=$1
  payload=$2
  python3 - "$nats_port" "$admin_user" "$admin_password" "$subject" "$payload" <<'PY'
import json
import socket
import sys

port, user, password, subject, payload = sys.argv[1:]
body = payload.encode()
connection = socket.create_connection(("127.0.0.1", int(port)), timeout=5)
connect = json.dumps({"user": user, "pass": password, "verbose": False})
connection.sendall(f"CONNECT {connect}\r\nPING\r\n".encode())
received = b""
while b"PONG\r\n" not in received:
    received += connection.recv(4096)
connection.sendall(
    f"PUB {subject} {len(body)}\r\n".encode() + body + b"\r\nPING\r\n"
)
received = b""
while b"PONG\r\n" not in received:
    received += connection.recv(4096)
connection.close()
PY
}

start_admin_with_seam() {
  output=$1
  seam=$2
  shift 2
  AWS_ACCESS_KEY_ID=$minio_user \
  AWS_SECRET_ACCESS_KEY=$minio_password \
  AWS_REGION=us-east-1 \
  S3_ENDPOINT="http://127.0.0.1:$minio_port" \
  CELLD_TEST_BUCKET=$bucket \
  CELLD_NATS_URLS="$admin_urls" \
  CELLD_NATS_ALLOW_INSECURE=on \
  CELLD_QUEUE_ADMIN_TEST_FAILPOINT="$seam" \
  RUST_LOG=celld=warn \
    "$celld_bin" queues "$@" --development \
      >"$output" 2>"$output.err" &
  started_admin_pid=$!
}

runtime_port() {
  case "$1" in
    a) echo "$base_http_port" ;;
    b) echo $((base_http_port + 1)) ;;
    c) echo $((base_http_port + 2)) ;;
    d) echo $((base_http_port + 3)) ;;
  esac
}

start_runtime() {
  slot=$1
  node=$2
  artifact=$3
  user=$4
  password=$5
  failpoint=$6
  kv_only=${7:-off}
  control_mode=${8:-authoritative}
  lifecycle_mode=${9:-false}
  publish_deadline_ms=${10:-180000}
  runtime_workers=${11:-1}
  deployment_generation=dqc-generation
  runtime_policies='[{"queue":"jobs","max_bytes":10485760,"max_messages":10000}]'
  if [ "$lifecycle_mode" = true ]; then
    deployment_generation=dqc-dormancy
    runtime_policies='[{"queue":"jobs","max_bytes":10485760,"max_messages":10000,"lifecycle":{"dormancy_enabled":true,"idle_after_seconds":60,"observation_window_seconds":1,"stable_observations":2,"archive_enabled":false,"archive_after_seconds":604800}}]'
  elif [ "$lifecycle_mode" = archive ]; then
    deployment_generation=dqc-hibernation
    runtime_policies='[{"queue":"jobs","max_bytes":10485760,"max_messages":10000,"lifecycle":{"dormancy_enabled":false,"idle_after_seconds":60,"observation_window_seconds":1,"stable_observations":2,"archive_enabled":true,"archive_after_seconds":604800}}]'
  fi
  deployment_generation=${CELLD_DQC_RUNTIME_DEPLOYMENT_GENERATION:-$deployment_generation}
  runtime_policies=${CELLD_DQC_RUNTIME_POLICIES:-$runtime_policies}
  runtime_generation=$((runtime_generation + 1))
  port=$(runtime_port "$slot")
  endpoint=http://127.0.0.1:$minio_port
  if [ "$slot" = a ]; then endpoint=http://127.0.0.1:$s3_proxy_port; fi
  CELLD_TEST_SCRIPT_PATH=$example_dir/index.js \
  CELLD_TEST_QUEUE_ARTIFACT_ID=$artifact \
  CELLD_TEST_QUEUE_BINDINGS=TASKS=jobs \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"jobs","max_batch_size":1,"max_batch_timeout":1,"max_retries":3}]' \
  CELLD_TEST_QUEUE_POLICIES=$runtime_policies \
  CELLD_TEST_BUCKET=$bucket \
  CELLD_TEST_DATA_DIR="$test_dir/data-$slot-$runtime_generation" \
  CELLD_NODE=$node \
  CELLD_TEST_GENERATION="$node-g$runtime_generation" \
  CELLD_TTL_MS=$lease_ttl_ms \
  CELLD_LEASE_LINGER_MS=0 \
  CELLD_NATS_URLS="$(credential_urls "$user" "$password")" \
  CELLD_NATS_NAMESPACE=distributed-control-test \
  CELLD_NATS_REPLICAS=$replicas \
  CELLD_NATS_ACK_WAIT_S=3 \
  CELLD_NATS_MODE=runtime \
  CELLD_NATS_ALLOW_INSECURE=on \
  CELLD_QUEUE_CONTROL_MODE=$control_mode \
  CELLD_QUEUE_KV_ONLY=$kv_only \
  CELLD_QUEUE_DEPLOYMENT_GENERATION=$deployment_generation \
  CELLD_QUEUE_PUBLISH_DEADLINE_MS=$publish_deadline_ms \
  CELLD_QUEUE_TEST_FAILPOINT="$failpoint" \
  CELLD_OUTPUT_GATE=0 \
  CELLD_WORKERS=$runtime_workers \
  AWS_ACCESS_KEY_ID=$minio_user \
  AWS_SECRET_ACCESS_KEY=$minio_password \
  AWS_REGION=us-east-1 \
  S3_ENDPOINT=$endpoint \
  RUST_LOG=celld=info,async_nats=warn \
    "$celld_bin" --listen "127.0.0.1:$port" \
      >"$test_dir/runtime-$slot-$runtime_generation.log" 2>&1 &
  started_pid=$!
  started_log=$test_dir/runtime-$slot-$runtime_generation.log
  case "$slot" in
    a) runtime_a_pid=$started_pid ;;
    b) runtime_b_pid=$started_pid ;;
    c) runtime_c_pid=$started_pid ;;
    d) runtime_d_pid=$started_pid ;;
  esac
  for attempt in $(seq 1 800); do
    curl -fsS "http://127.0.0.1:$port/__celld/ready" >/dev/null 2>&1 && return 0
    kill -0 "$started_pid" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

stop_runtime() {
  slot=$1
  signal=${2:-TERM}
  case "$slot" in
    a) pid=$runtime_a_pid ;;
    b) pid=$runtime_b_pid ;;
    c) pid=$runtime_c_pid ;;
    d) pid=$runtime_d_pid ;;
  esac
  [ -n "$pid" ] || return 0
  kill -"$signal" "$pid" 2>/dev/null || true
  if [ "$signal" != STOP ]; then
    wait "$pid" 2>/dev/null || true
    case "$slot" in
      a) runtime_a_pid= ;;
      b) runtime_b_pid= ;;
      c) runtime_c_pid= ;;
      d) runtime_d_pid= ;;
    esac
  fi
}

queue_status() {
  curl -fsS "http://127.0.0.1:$(runtime_port "$1")/__celld/queues/status"
}

processed_count() {
  count=$(curl -fsS "http://127.0.0.1:$(runtime_port "$1")/processed" 2>/dev/null |
    jq -r 'length' 2>/dev/null || true)
  case "$count" in
    ''|*[!0-9]*) echo 0 ;;
    *) echo "$count" ;;
  esac
}

total_processed() {
  total=0
  for slot in a b c d; do
    total=$((total + $(processed_count "$slot")))
  done
  echo "$total"
}

start_lifecycle_controller() {
  plan=$1
  shift
  controller_generation=$((controller_generation + 1))
  log=$test_dir/lifecycle-controller-$controller_generation.log
  AWS_ACCESS_KEY_ID=$minio_user \
  AWS_SECRET_ACCESS_KEY=$minio_password \
  AWS_REGION=us-east-1 \
  S3_ENDPOINT="http://127.0.0.1:$minio_port" \
  CELLD_TEST_BUCKET=$bucket \
  CELLD_NATS_URLS="$admin_urls" \
  CELLD_NATS_ALLOW_INSECURE=on \
  RUST_LOG=celld=info,async_nats=warn \
    "$celld_bin" queues lifecycle-controller --plan "$plan" \
      --poll-seconds 1 --timeout-seconds 20 --development "$@" \
      >"$log" 2>&1 &
  lifecycle_controller_pid=$!
}

start_lifecycle_controller_with_admin_seam() {
  plan=$1
  seam=$2
  timeout_seconds=$3
  shift 3
  archive_endpoint=${CELLD_DQC_CONTROLLER_S3_ENDPOINT:-http://127.0.0.1:$minio_port}
  controller_generation=$((controller_generation + 1))
  log=$test_dir/lifecycle-controller-$controller_generation.log
  AWS_ACCESS_KEY_ID=$minio_user \
  AWS_SECRET_ACCESS_KEY=$minio_password \
  AWS_REGION=us-east-1 \
  S3_ENDPOINT="$archive_endpoint" \
  CELLD_TEST_BUCKET=$bucket \
  CELLD_NATS_URLS="$admin_urls" \
  CELLD_NATS_ALLOW_INSECURE=on \
  CELLD_QUEUE_ADMIN_TEST_FAILPOINT="$seam" \
    RUST_LOG=celld=info,async_nats=warn \
    "$celld_bin" queues lifecycle-controller --plan "$plan" \
      --poll-seconds 1 --timeout-seconds "$timeout_seconds" --development "$@" \
      >"$log" 2>&1 &
  lifecycle_controller_pid=$!
}

start_lifecycle_controller_with_hibernation_failpoint() {
  plan=$1
  phase=$2
  controller_generation=$((controller_generation + 1))
  log=$test_dir/lifecycle-controller-$controller_generation.log
  AWS_ACCESS_KEY_ID=$minio_user \
  AWS_SECRET_ACCESS_KEY=$minio_password \
  AWS_REGION=us-east-1 \
  S3_ENDPOINT="http://127.0.0.1:$minio_port" \
  CELLD_TEST_BUCKET=$bucket \
  CELLD_NATS_URLS="$admin_urls" \
  CELLD_NATS_ALLOW_INSECURE=on \
  CELLD_QUEUE_TEST_FAIL_AFTER_HIBERNATION_PHASE=$phase \
  RUST_LOG=celld=info,async_nats=warn \
    "$celld_bin" queues lifecycle-controller --plan "$plan" \
      --poll-seconds 1 --timeout-seconds 1 --development \
      >"$log" 2>&1 &
  lifecycle_controller_pid=$!
}

stop_lifecycle_controller() {
  [ -n "$lifecycle_controller_pid" ] || return 0
  kill "$lifecycle_controller_pid" 2>/dev/null || true
  wait "$lifecycle_controller_pid" 2>/dev/null || true
  lifecycle_controller_pid=
}

wait_lifecycle_state() {
  plan=$1
  expected=$2
  for attempt in $(seq 1 800); do
    state=$(admin_cmd lifecycle-describe --plan "$plan" --queue jobs \
      2>/dev/null | jq -r '.effective_state' 2>/dev/null || true)
    [ "$state" = "$expected" ] && return 0
    if [ -n "$lifecycle_controller_pid" ]; then
      kill -0 "$lifecycle_controller_pid" 2>/dev/null ||
        fail "lifecycle controller stopped while waiting for $expected"
    fi
    sleep 0.05
  done
  return 1
}

describe() {
  admin_cmd describe --plan "$1" --queue jobs
}

wait_operation_state() {
  plan=$1
  kind=$2
  state=$3
  for attempt in $(seq 1 600); do
    description=$(describe "$plan" 2>/dev/null || echo '{}')
    matched=$(printf '%s' "$description" | jq -r \
      --arg kind "$kind" --arg state "$state" '
        .distributed_control.latest_operation.kind == $kind and
        .distributed_control.latest_operation.state == $state' \
      2>/dev/null || true)
    [ "$matched" = true ] && return 0
    sleep 0.05
  done
  return 1
}

latest_operation_id() {
  describe "$1" | jq -er '.distributed_control.latest_operation.operation_id'
}

resume_latest_operation() {
  plan=$1
  output=$2
  operation_id=$(latest_operation_id "$plan")
  admin_cmd operation-resume --plan "$plan" --queue jobs \
    --operation-id "$operation_id" >"$output"
  jq -e '.state == "complete"' "$output" >/dev/null ||
    fail "operation $operation_id did not resume to complete"
}

if [ ! -x "$celld_bin" ]; then fail "build celld first"; fi
for command in "$nats_bin" "$minio_bin" "$mc_bin" jq curl python3; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done
case "$replicas" in
  1|3) ;;
  *) fail "CELLD_DQC_REPLICAS must be 1 or 3" ;;
esac

: >"$publisher_gate"
: >"$consumer_gate"
jq -n '[{queue:"jobs",max_bytes:10485760,max_messages:10000}]' \
  >"$test_dir/policies.json"
jq -n '[{queue:"jobs",max_batch_size:1,max_batch_timeout:1,max_retries:3,artifact_id:"artifact-a"}]' \
  >"$test_dir/consumers-a.json"
jq '.[0].artifact_id = "artifact-b"' "$test_dir/consumers-a.json" \
  >"$test_dir/consumers-b.json"
"$celld_bin" queues plan --namespace distributed-control-test \
  --policies "$test_dir/policies.json" --consumers "$test_dir/consumers-a.json" \
  --replicas "$replicas" --ack-wait-seconds 3 --generation dqc-generation \
  --control-mode authoritative >"$test_dir/plan-a.json"
"$celld_bin" queues plan --namespace distributed-control-test \
  --policies "$test_dir/policies.json" --consumers "$test_dir/consumers-b.json" \
  --replicas "$replicas" --ack-wait-seconds 3 --generation dqc-generation \
  --control-mode authoritative >"$test_dir/plan-b.json"
"$celld_bin" queues plan --namespace distributed-control-test \
  --policies "$test_dir/policies.json" --consumers "$test_dir/consumers-b.json" \
  --replicas "$replicas" --ack-wait-seconds 3 --generation dqc-generation \
  --control-mode authoritative --kv-only >"$test_dir/plan-kv.json"
jq '.[0].lifecycle = {
      dormancy_enabled:true,
      idle_after_seconds:60,
      observation_window_seconds:1,
      stable_observations:2,
      archive_enabled:false,
      archive_after_seconds:604800
    }' "$test_dir/policies.json" >"$test_dir/policies-dormancy.json"
"$celld_bin" queues plan --namespace distributed-control-test \
  --policies "$test_dir/policies-dormancy.json" --consumers "$test_dir/consumers-b.json" \
  --replicas "$replicas" --ack-wait-seconds 3 --generation dqc-dormancy \
  --control-mode authoritative --kv-only >"$test_dir/plan-dormancy.json"
jq '.[0].lifecycle = {
      dormancy_enabled:false,
      idle_after_seconds:60,
      observation_window_seconds:1,
      stable_observations:2,
      archive_enabled:true,
      archive_after_seconds:604800
    }' "$test_dir/policies.json" >"$test_dir/policies-hibernation.json"
"$celld_bin" queues plan --namespace distributed-control-test \
  --policies "$test_dir/policies-hibernation.json" --consumers "$test_dir/consumers-b.json" \
  --replicas "$replicas" --ack-wait-seconds 3 --generation dqc-hibernation \
  --control-mode authoritative --kv-only >"$test_dir/plan-hibernation.json"
jq '.[0].max_bytes = 12582912 |
    .[0].lifecycle.idle_after_seconds = 120' \
  "$test_dir/policies-hibernation.json" >"$test_dir/policies-hibernation-v2.json"
"$celld_bin" queues plan --namespace distributed-control-test \
  --policies "$test_dir/policies-hibernation-v2.json" --consumers "$test_dir/consumers-b.json" \
  --replicas "$replicas" --ack-wait-seconds 3 --generation dqc-hibernation-v2 \
  --control-mode authoritative --kv-only >"$test_dir/plan-hibernation-v2.json"
"$celld_bin" queues permissions --plan "$test_dir/plan-a.json" \
  >"$test_dir/permissions.json"
revision_a=$(jq -er '.resources[0].consumer.consumer_revision' "$test_dir/plan-a.json")
revision_b=$(jq -er '.resources[0].consumer.consumer_revision' "$test_dir/plan-b.json")
control_bucket=$(jq -er '"CELLD_Q_ADMIN_" + (.namespace_digest[0:12] | ascii_upcase)' \
  "$test_dir/plan-a.json")
control_resource=$(jq -er '.resources[0].primary.name' "$test_dir/plan-a.json")

export MINIO_ROOT_USER=$minio_user
export MINIO_ROOT_PASSWORD=$minio_password
export MC_CONFIG_DIR=$test_dir/mc-config
"$minio_bin" server "$test_dir/minio" --address "127.0.0.1:$minio_port" \
  --console-address "127.0.0.1:$minio_console_port" >"$test_dir/minio.log" 2>&1 &
minio_pid=$!
for attempt in $(seq 1 500); do
  curl -fsS "http://127.0.0.1:$minio_port/minio/health/live" >/dev/null 2>&1 && break
  kill -0 "$minio_pid" 2>/dev/null || fail "MinIO stopped during startup"
  sleep 0.05
done
curl -fsS "http://127.0.0.1:$minio_port/minio/health/live" >/dev/null ||
  fail "MinIO did not become ready"
minio_initialized=false
for attempt in $(seq 1 200); do
  if "$mc_bin" alias set celld-dqc "http://127.0.0.1:$minio_port" \
    "$minio_user" "$minio_password" >/dev/null 2>&1; then
    minio_initialized=true
    break
  fi
  kill -0 "$minio_pid" 2>/dev/null || fail "MinIO stopped during initialization"
  sleep 0.05
done
[ "$minio_initialized" = true ] || fail "MinIO did not finish initialization"
"$mc_bin" mb --ignore-existing "celld-dqc/$bucket" >/dev/null

python3 "$example_dir/../nats-queue-failure-domain/fault_proxy.py" \
  --port "$s3_proxy_port" --target-port "$minio_port" \
  --control-port "$s3_proxy_control_port" >"$test_dir/s3-proxy.log" 2>&1 &
s3_proxy_pid=$!
for attempt in $(seq 1 300); do
  curl -fsS "http://127.0.0.1:$s3_proxy_control_port/state" >/dev/null 2>&1 && break
  kill -0 "$s3_proxy_pid" 2>/dev/null || fail "S3 fault proxy stopped during startup"
  sleep 0.05
done
curl -fsS "http://127.0.0.1:$s3_proxy_control_port/state" >/dev/null ||
  fail "S3 fault proxy did not become ready"

prepare_nats_configs true
for index in $(seq 1 "$replicas"); do start_nats_node "$index"; done
wait_nats_cluster || fail "NATS R$replicas did not become ready"
nats_urls=$(credential_urls "$old_user" "$old_password")
admin_urls=$(credential_urls "$admin_user" "$admin_password")

admin_cmd reconcile --plan "$test_dir/plan-a.json" >"$test_dir/reconcile.json"
wait_r3_resources || fail "R3 queue-control resources did not become current"

# A live schema-capable legacy runtime has a valid node lease but does not
# advertise authority readiness. It must block activation rather than vanish
# from the participant gate during a staged rollout.
start_runtime c dqc-node-legacy artifact-a "$old_user" "$old_password" '' off legacy ||
  fail "legacy rollout fixture did not become ready"
if admin_cmd control-activate --plan "$test_dir/plan-a.json" --queue jobs \
  --timeout-seconds 20 >"$test_dir/legacy-activate.json" \
  2>"$test_dir/legacy-activate.err"; then
  fail "live legacy runtime did not block authoritative activation"
fi
grep -q 'capability gate is blocked' "$test_dir/legacy-activate.err" ||
  fail "legacy activation rejection did not identify the capability gate"
stop_runtime c KILL
sleep "$(awk "BEGIN { print ($lease_ttl_ms + 1000) / 1000 }")"
evidence "live legacy runtime blocked authority activation instead of being omitted"

failpoints_a="publisher_after_admission:jobs:wait-file=$publisher_gate;consumer_before_dispatch:jobs:wait-file=$consumer_gate"
start_runtime a dqc-node-a artifact-a "$old_user" "$old_password" "$failpoints_a" ||
  fail "authoritative runtime A did not pass its signed join gate"
runtime_a_log=$started_log
start_runtime b dqc-node-b artifact-b "$old_user" "$old_password" \
  'control_ack_after_persist:lost-response;control_notification:drop' ||
  fail "authoritative runtime B did not pass its signed join gate"
runtime_b_log=$started_log

admin_cmd control-activate --plan "$test_dir/plan-a.json" --queue jobs \
  --timeout-seconds 20 >"$test_dir/activate.json"
jq -e '.state == "complete" and (.participants | length) == 2 and
  (.valid_acks | length) == 2' "$test_dir/activate.json" >/dev/null ||
  fail "authority activation lacked two signed participant ACKs"
grep -q 'queue_control_record_response_recovered' "$runtime_b_log" ||
  fail "lost ACK response seam did not recover the persisted signed record"
grep -q 'queue_control_notification_dropped' "$runtime_b_log" ||
  fail "notification-drop seam did not execute"
evidence "signed membership, join ACK, lost-response readback, and periodic repair activated authority"

# Hold a real binding call after local admission and before its PubAck. The
# ingress operation must remain committed, not complete, until settled catches
# the frozen accepted watermark.
rm -f "$publisher_gate" "$publisher_gate.entered"
curl -fsS -X POST "http://127.0.0.1:$base_http_port/enqueue" \
  -H 'content-type: application/json' --data '{"publisherBarrier":true}' \
  >"$test_dir/publisher-call.json" 2>"$test_dir/publisher-call.err" &
publisher_pid=$!
require_file "$publisher_gate.entered" "$publisher_pid" "publisher binding"
start_admin_with_seam "$test_dir/publisher-pause.json" '' pause \
  --plan "$test_dir/plan-a.json" --queue jobs --ingress-only --timeout-seconds 20
publisher_pause_pid=$started_admin_pid
wait_operation_state "$test_dir/plan-a.json" pause committed ||
  fail "publisher barrier operation did not commit"
queue_status a | jq -e '.publisher_watermarks.jobs.accepted >= 1 and
  .publisher_watermarks.jobs.settled == 0 and
  .publisher_watermarks.jobs.barrier_lag >= 1' >/dev/null ||
  fail "admitted publish was absent from the frozen publisher barrier"
kill -0 "$publisher_pause_pid" 2>/dev/null ||
  fail "ingress pause completed before the admitted publish settled"
: >"$publisher_gate"
wait "$publisher_pid" || fail "held publish did not complete after release"
wait "$publisher_pause_pid" || fail "publisher barrier pause did not complete"
jq -e '.state == "complete" and ([.publisher_lag[]] | add // 0) == 0' \
  "$test_dir/publisher-pause.json" >/dev/null ||
  fail "publisher barrier completion retained local lag"
admin_cmd resume --plan "$test_dir/plan-a.json" --queue jobs --ingress-only \
  --timeout-seconds 20 >"$test_dir/publisher-resume.json"
evidence "admitted/pre-PubAck work delayed completion until the per-queue watermark settled"

# Hold the coordinator after it commits the frozen participant snapshot. C
# joins afterward, installs that tuple before readiness, and cannot enlarge the
# already-committed operation.
joiner_gate=$test_dir/joiner-release
rm -f "$joiner_gate" "$joiner_gate.entered"
start_admin_with_seam "$test_dir/joiner-pause.json" \
  "before_ack_wait:wait-file=$joiner_gate" pause \
  --plan "$test_dir/plan-a.json" --queue jobs --delivery-only --timeout-seconds 20
joiner_pause_pid=$started_admin_pid
require_file "$joiner_gate.entered" "$joiner_pause_pid" "joiner snapshot"
wait_operation_state "$test_dir/plan-a.json" pause committed ||
  fail "joiner fixture did not commit before C started"
committed_epoch=$(describe "$test_dir/plan-a.json" |
  jq -er '.distributed_control.epoch')
start_runtime c dqc-node-c artifact-b "$old_user" "$old_password" '' ||
  fail "joining runtime did not install current control before readiness"
runtime_c_log=$started_log
queue_status c | jq -e --argjson epoch "$committed_epoch" '
  .distributed_control.jobs.epoch == $epoch and
  .distributed_control.jobs.acknowledged == true and
  .pause.jobs.delivery == true' >/dev/null ||
  fail "joiner became ready without the committed paused tuple"
: >"$joiner_gate"
wait "$joiner_pause_pid" || fail "frozen-set pause did not complete after coordinator release"
jq -e '(.participants | length) == 2 and
  ([.participants[].node_id] | index("dqc-node-c")) == null' \
  "$test_dir/joiner-pause.json" >/dev/null ||
  fail "post-snapshot joiner changed the frozen participant set"
admin_cmd resume --plan "$test_dir/plan-a.json" --queue jobs --delivery-only \
  --timeout-seconds 20 >"$test_dir/joiner-resume.json"
evidence "post-snapshot joiner was excluded from the old barrier but gated on current control"

# Kill a coordinator after the authority CAS but before it durably marks the
# operation committed. operation-resume must recognize the exact tuple,
# project it, collect ACKs, and finish without an unguarded rewrite.
controller_gate=$test_dir/controller-release
rm -f "$controller_gate" "$controller_gate.entered"
start_admin_with_seam "$test_dir/controller-crash.json" \
  "after_control_commit:wait-file=$controller_gate" pause \
  --plan "$test_dir/plan-a.json" --queue jobs --ingress-only --timeout-seconds 20
controller_pid=$started_admin_pid
require_file "$controller_gate.entered" "$controller_pid" "controller restart"
kill "$controller_pid"
wait "$controller_pid" 2>/dev/null || true
resume_latest_operation "$test_dir/plan-a.json" "$test_dir/controller-resume.json"
admin_cmd resume --plan "$test_dir/plan-a.json" --queue jobs --ingress-only \
  --timeout-seconds 20 >"$test_dir/controller-cleanup.json"
evidence "controller restart resumed the durable post-CAS operation record"

# Writer A freezes its expected revision. Writer B commits first; releasing A
# must produce a typed conflict containing the newly observed tuple.
stale_gate=$test_dir/stale-writer-release
rm -f "$stale_gate" "$stale_gate.entered"
start_admin_with_seam "$test_dir/stale-writer.json" \
  "before_control_cas:wait-file=$stale_gate" pause \
  --plan "$test_dir/plan-a.json" --queue jobs --delivery-only --timeout-seconds 20
stale_pid=$started_admin_pid
require_file "$stale_gate.entered" "$stale_pid" "stale writer"
admin_cmd pause --plan "$test_dir/plan-a.json" --queue jobs --delivery-only \
  --timeout-seconds 20 >"$test_dir/winning-writer.json"
: >"$stale_gate"
if wait "$stale_pid"; then fail "stale CAS writer unexpectedly succeeded"; fi
grep -q 'QUEUE_CONTROL_CAS_CONFLICT observed_epoch=.* observed_revision=' \
  "$test_dir/stale-writer.json.err" ||
  fail "stale writer did not report the observed epoch and revision"
admin_cmd resume --plan "$test_dir/plan-a.json" --queue jobs --delivery-only \
  --timeout-seconds 20 >"$test_dir/stale-cleanup.json"
evidence "concurrent administrators produced one CAS winner and one explicit stale-writer conflict"

# A killed participant is still frozen while its lease is live. Completion is
# legal only after both signed registration and matching node lease expire.
dead_node_gate=$test_dir/dead-node-release
rm -f "$dead_node_gate" "$dead_node_gate.entered"
start_admin_with_seam "$test_dir/dead-node-pause.json" \
  "before_control_cas:wait-file=$dead_node_gate" pause \
  --plan "$test_dir/plan-a.json" --queue jobs --delivery-only --timeout-seconds 20
dead_node_pause_pid=$started_admin_pid
require_file "$dead_node_gate.entered" "$dead_node_pause_pid" "dead-node snapshot"
kill -9 "$runtime_c_pid"
wait "$runtime_c_pid" 2>/dev/null || true
runtime_c_pid=
: >"$dead_node_gate"
wait "$dead_node_pause_pid" || fail "dead-node pause did not complete after lease expiry"
jq -e '.state == "complete" and (.exclusions | length) == 1 and
  .exclusions[0].identity.node_id == "dqc-node-c" and
  .exclusions[0].self_fence_observed_at_ms >= .exclusions[0].node_lease_expired_at_ms' \
  "$test_dir/dead-node-pause.json" >/dev/null ||
  fail "dead participant was not retained through lease expiry and explicitly excluded"
admin_cmd resume --plan "$test_dir/plan-a.json" --queue jobs --delivery-only \
  --timeout-seconds 20 >"$test_dir/dead-node-resume.json"
evidence "dead runtime stayed required until registration and node-lease self-fence deadlines"

# Hold an R1 delivery after pull. Advance handoff one durable phase at a time,
# killing the controller at each pre-ACK boundary. A loses its S3 lease before
# phase two, so it is fenced/excluded; releasing the old claim after phase
# three must NAK it rather than start the stale handler.
rm -f "$consumer_gate" "$consumer_gate.entered"
count_a_before=$(processed_count a)
count_b_before=$(processed_count b)
curl -fsS -X POST "http://127.0.0.1:$base_http_port/enqueue" \
  -H 'content-type: application/json' --data '{"handoffFence":true}' \
  >"$test_dir/handoff-enqueue.json"
require_file "$consumer_gate.entered" "$runtime_a_pid" "pre-dispatch consumer"

phase1_gate=$test_dir/handoff-phase1-release
rm -f "$phase1_gate" "$phase1_gate.entered"
start_admin_with_seam "$test_dir/handoff-phase1.json" \
  "before_ack_wait:wait-file=$phase1_gate" handoff \
  --plan "$test_dir/plan-a.json" --queue jobs \
  --from-revision "$revision_a" --to-revision "$revision_b" --timeout-seconds 20
phase1_pid=$started_admin_pid
require_file "$phase1_gate.entered" "$phase1_pid" "handoff phase one"
phase1=$(describe "$test_dir/plan-a.json")
printf '%s' "$phase1" | jq -e --arg revision "$revision_a" '
  .distributed_control.desired.delivery_paused == true and
  .distributed_control.desired.active_consumer_revision == $revision' >/dev/null ||
  fail "handoff phase one did not commit paused R1"
[ "$(processed_count a)" -eq "$count_a_before" ] ||
  fail "R1 handler started during handoff phase one"
kill "$phase1_pid"
wait "$phase1_pid" 2>/dev/null || true
resume_latest_operation "$test_dir/plan-a.json" "$test_dir/handoff-phase1-resume.json"

phase2_snapshot_gate=$test_dir/handoff-phase2-snapshot-release
phase2_gate=$test_dir/handoff-phase2-release
rm -f "$phase2_snapshot_gate" "$phase2_snapshot_gate.entered" \
  "$phase2_gate" "$phase2_gate.entered"
start_admin_with_seam "$test_dir/handoff-phase2.json" \
  "before_control_cas:wait-file=$phase2_snapshot_gate;before_ack_wait:wait-file=$phase2_gate" handoff \
  --plan "$test_dir/plan-a.json" --queue jobs \
  --from-revision "$revision_a" --to-revision "$revision_b" --timeout-seconds 20
phase2_pid=$started_admin_pid
require_file "$phase2_snapshot_gate.entered" "$phase2_pid" "handoff phase-two snapshot"
curl -fsS -X POST "http://127.0.0.1:$s3_proxy_control_port/fault" \
  -H 'content-type: application/json' \
  --data '{"blackhole":true,"closeExisting":true}' >/dev/null
for attempt in $(seq 1 400); do
  kill -0 "$runtime_a_pid" 2>/dev/null || break
  sleep 0.05
done
kill -0 "$runtime_a_pid" 2>/dev/null &&
  fail "runtime A did not self-fence after losing its S3 lease"
wait "$runtime_a_pid" 2>/dev/null || true
runtime_a_pid=
: >"$phase2_snapshot_gate"
require_file "$phase2_gate.entered" "$phase2_pid" "handoff phase two"
phase2=$(describe "$test_dir/plan-a.json")
printf '%s' "$phase2" | jq -e --arg revision "$revision_b" '
  .distributed_control.desired.delivery_paused == true and
  .distributed_control.desired.active_consumer_revision == $revision' >/dev/null ||
  fail "handoff phase two did not commit paused R2"
[ "$(processed_count a)" -le "$count_a_before" ] ||
  fail "R1 handler started during handoff phase two"
kill "$phase2_pid"
wait "$phase2_pid" 2>/dev/null || true
resume_latest_operation "$test_dir/plan-a.json" "$test_dir/handoff-phase2-resume.json"
jq -e '(.exclusions | length) == 1 and
  .exclusions[0].identity.node_id == "dqc-node-a"' \
  "$test_dir/handoff-phase2-resume.json" >/dev/null ||
  fail "lease-expired R1 participant was not explicitly excluded in phase two"

phase3_gate=$test_dir/handoff-phase3-release
rm -f "$phase3_gate" "$phase3_gate.entered"
start_admin_with_seam "$test_dir/handoff-phase3.json" \
  "before_ack_wait:wait-file=$phase3_gate" handoff \
  --plan "$test_dir/plan-a.json" --queue jobs \
  --from-revision "$revision_a" --to-revision "$revision_b" --timeout-seconds 20
phase3_pid=$started_admin_pid
require_file "$phase3_gate.entered" "$phase3_pid" "handoff phase three"
phase3=$(describe "$test_dir/plan-a.json")
printf '%s' "$phase3" | jq -e --arg revision "$revision_b" '
  .distributed_control.desired.delivery_paused == false and
  .distributed_control.desired.active_consumer_revision == $revision' >/dev/null ||
  fail "handoff phase three did not commit resumed R2"
[ "$(processed_count a)" -le "$count_a_before" ] ||
  fail "R1 handler started during handoff phase three"
kill "$phase3_pid"
wait "$phase3_pid" 2>/dev/null || true
resume_latest_operation "$test_dir/plan-a.json" "$test_dir/handoff-phase3-resume.json"
: >"$consumer_gate"
for attempt in $(seq 1 600); do
  count_b=$(processed_count b)
  [ "$count_b" -ge $((count_b_before + 1)) ] && break
  sleep 0.05
done
[ "$(processed_count a)" -le "$count_a_before" ] ||
  fail "stale R1 handler started after the final handoff epoch"
[ "$count_b" -ge $((count_b_before + 1)) ] ||
  fail "R2 did not recover the NAKed R1 claim after handoff"
evidence "three separately resumed handoff epochs prevented a stale R1 handler start and fenced an expired lease"

stop_runtime a KILL

# Rotate onto an overlapping runtime credential, then revoke the old user and
# prove both least privilege and authoritative operations still work.
start_runtime d dqc-node-d artifact-b "$new_user" "$new_password" '' ||
  fail "replacement runtime did not join with the rotated credential"
runtime_d_log=$started_log
stop_runtime b TERM
sleep "$(awk "BEGIN { print ($lease_ttl_ms + 1000) / 1000 }")"
prepare_nats_configs false
for pid in "$nats_pid_1" "$nats_pid_2" "$nats_pid_3"; do
  [ -n "$pid" ] && kill -HUP "$pid"
done
sleep 0.5
if python3 "$example_dir/runtime-permission-probe.py" --port "$nats_port" \
  --user "$old_user" --password "$old_password" >/dev/null 2>&1; then
  fail "revoked runtime credential still authenticated"
fi
python3 "$example_dir/runtime-permission-probe.py" --port "$nats_port" \
  --user "$new_user" --password "$new_password" \
  --provisioner-user "$admin_user" --provisioner-password "$admin_password" \
  --control-bucket "$control_bucket" --control-resource "$control_resource" \
  >"$test_dir/rotated-permission.txt"
admin_cmd pause --plan "$test_dir/plan-b.json" --queue jobs --ingress-only \
  --timeout-seconds 20 >"$test_dir/rotated-pause.json"
admin_cmd resume --plan "$test_dir/plan-b.json" --queue jobs --ingress-only \
  --timeout-seconds 20 >"$test_dir/rotated-resume.json"
evidence "overlapping runtime credential rotation preserved least privilege and distributed control"

# Prove the dual-write rollback window before compatibility retirement. The
# coordinator rebuilds metadata first, commits authority=false with ACK
# evidence, reconcile preserves the desired tuple, and a new epoch can safely
# reactivate KV authority.
admin_cmd control-deactivate --plan "$test_dir/plan-b.json" --queue jobs \
  --timeout-seconds 20 >"$test_dir/control-deactivate.json"
jq -e '.state == "complete" and .authority_enabled == false' \
  "$test_dir/control-deactivate.json" >/dev/null ||
  fail "dual-write authority deactivation did not complete"
admin_cmd reconcile --plan "$test_dir/plan-b.json" \
  >"$test_dir/rollback-reconcile.json"
admin_cmd control-activate --plan "$test_dir/plan-b.json" --queue jobs \
  --timeout-seconds 20 >"$test_dir/control-reactivate.json"
jq -e '.state == "complete" and .authority_enabled == true' \
  "$test_dir/control-reactivate.json" >/dev/null ||
  fail "dual-write authority reactivation did not complete"
evidence "dual-write authority rollback reconciled the committed tuple and reactivated safely"

if [ "$replicas" -eq 3 ]; then
  # Stop the current KV stream leader after a writer freezes its base revision,
  # let Raft elect a replacement, then release the CAS and rejoin the old
  # replica from its disk.
  leader_gate=$test_dir/leader-cas-release
  rm -f "$leader_gate" "$leader_gate.entered"
  start_admin_with_seam "$test_dir/leader-loss-pause.json" \
    "before_control_cas:wait-file=$leader_gate" pause \
    --plan "$test_dir/plan-b.json" --queue jobs --ingress-only --timeout-seconds 30
  leader_admin_pid=$started_admin_pid
  require_file "$leader_gate.entered" "$leader_admin_pid" "leader-loss CAS"
  kv_stream=KV_$control_bucket
  leader=$(curl -fsS \
    "http://127.0.0.1:$nats_monitor_port/jsz?streams=true&config=true" |
    jq -er --arg stream "$kv_stream" '
      [.account_details[].stream_detail[]? | select(.name == $stream)][0].cluster.leader')
  case "$leader" in
    nats-1) lost_index=1; lost_pid=$nats_pid_1; nats_pid_1= ;;
    nats-2) lost_index=2; lost_pid=$nats_pid_2; nats_pid_2= ;;
    nats-3) lost_index=3; lost_pid=$nats_pid_3; nats_pid_3= ;;
    *) fail "could not identify KV leader: $leader" ;;
  esac
  kill -9 "$lost_pid"
  wait "$lost_pid" 2>/dev/null || true
  new_leader=
  for attempt in $(seq 1 600); do
    for index in 1 2 3; do
      [ "$index" -eq "$lost_index" ] && continue
      state=$(curl -fsS \
        "http://127.0.0.1:$((nats_monitor_port + index - 1))/jsz?streams=true&config=true" \
        2>/dev/null || true)
      new_leader=$(printf '%s' "$state" | jq -r --arg stream "$kv_stream" '
        [.account_details[].stream_detail[]? | select(.name == $stream)][0].cluster.leader // ""' \
        2>/dev/null || true)
      [ -n "$new_leader" ] && [ "$new_leader" != "$leader" ] && break 2
    done
    sleep 0.05
  done
  [ -n "$new_leader" ] && [ "$new_leader" != "$leader" ] ||
    fail "KV stream did not elect a new leader"
  : >"$leader_gate"
  wait "$leader_admin_pid" || fail "CAS did not complete after KV leader loss"
  jq -e '.state == "complete"' "$test_dir/leader-loss-pause.json" >/dev/null ||
    fail "leader-loss operation lacked complete evidence"
  start_nats_node "$lost_index"
  for attempt in $(seq 1 400); do
    grep -q "Server is ready" "$test_dir/nats-$lost_index.log" 2>/dev/null && break
    sleep 0.05
  done
  grep -q "Server is ready" "$test_dir/nats-$lost_index.log" ||
    fail "stopped NATS replica did not restart"
  wait_r3_resources || fail "KV and queue replicas did not recover from disk"
  admin_cmd resume --plan "$test_dir/plan-b.json" --queue jobs --ingress-only \
    --timeout-seconds 30 >"$test_dir/leader-loss-resume.json"
  evidence "KV leader loss during CAS elected a replacement and the disk replica recovered current"
fi

# Retire the compatibility projection only after the live evidence above. A
# KV-only operation first commits compatibility_projection=false, reconcile
# then removes metadata, and a fresh KV-only runtime must pass its join gate.
admin_cmd pause --plan "$test_dir/plan-kv.json" --queue jobs --ingress-only \
  --timeout-seconds 20 >"$test_dir/kv-only-pause.json"
jq -e '.state == "complete" and .compatibility_projection == false' \
  "$test_dir/kv-only-pause.json" >/dev/null ||
  fail "KV-only authority transition did not disable the compatibility projection"
admin_cmd resume --plan "$test_dir/plan-kv.json" --queue jobs --ingress-only \
  --timeout-seconds 20 >"$test_dir/kv-only-resume.json"
admin_cmd reconcile --plan "$test_dir/plan-kv.json" >"$test_dir/kv-only-reconcile.json"
stop_runtime d TERM
sleep "$(awk "BEGIN { print ($lease_ttl_ms + 1000) / 1000 }")"
start_runtime d dqc-node-e artifact-b "$new_user" "$new_password" '' on ||
  fail "KV-only runtime did not pass the authoritative join gate"
admin_cmd pause --plan "$test_dir/plan-kv.json" --queue jobs --delivery-only \
  --timeout-seconds 20 >"$test_dir/kv-only-runtime-pause.json"
admin_cmd resume --plan "$test_dir/plan-kv.json" --queue jobs --delivery-only \
  --timeout-seconds 20 >"$test_dir/kv-only-runtime-resume.json"
queue_status d | jq -e '.distributed_control.jobs.authority_enabled == true and
  .distributed_control.jobs.acknowledged == true' >/dev/null ||
  fail "KV-only runtime did not expose its authoritative acknowledged tuple"
evidence "compatibility metadata retired only after evidence and a KV-only restart passed"

drain_gate=$test_dir/drain-release
rm -f "$drain_gate" "$drain_gate.entered"
start_admin_with_seam "$test_dir/drain.json" \
  "before_ack_wait:wait-file=$drain_gate" drain \
  --plan "$test_dir/plan-kv.json" --queue jobs --timeout-seconds 20
drain_pid=$started_admin_pid
require_file "$drain_gate.entered" "$drain_pid" "distributed drain"
kill "$drain_pid"
wait "$drain_pid" 2>/dev/null || true
resume_latest_operation "$test_dir/plan-kv.json" "$test_dir/drain-resume-operation.json"
jq -e '.kind == "drain" and .state == "complete" and
  .desired.ingress_paused == true and (.postcondition | contains("stable"))' \
  "$test_dir/drain-resume-operation.json" >/dev/null ||
  fail "restarted distributed drain did not require its ingress barrier and stable samples"
admin_cmd resume --plan "$test_dir/plan-kv.json" --queue jobs --ingress-only \
  --timeout-seconds 20 >"$test_dir/drain-resume.json"
evidence "controller-restarted drain completed only after its fleet ingress barrier and stable zero samples"

# IQ-004: move from observe-only lifecycle state to a real consumer dormancy
# cycle while retaining the stream. Restart with an opt-in policy so the
# existing legacy/capability-gate cases above remain independently meaningful.
stop_runtime c TERM
stop_runtime d TERM
sleep "$(awk "BEGIN { print ($lease_ttl_ms + 1000) / 1000 }")"
admin_cmd reconcile --plan "$test_dir/plan-dormancy.json" \
  >"$test_dir/dormancy-reconcile.json"
start_runtime b dqc-dormancy-a artifact-b "$new_user" "$new_password" \
  'publisher_ack_after_persist:jobs:0:lost-response' on authoritative true ||
  fail "first dormancy runtime did not start"
start_runtime c dqc-dormancy-b artifact-b "$new_user" "$new_password" \
  '' on authoritative true || fail "second dormancy runtime did not start"

# IQ-008 boundary: hold the controller after its signed fleet delivery fence
# but before the final idle recheck. Ingress remains legal in quiescing, so a
# concurrent publish must land durably, keep its binding call pending, abort
# dormancy, and settle exactly once after active materialization is restored.
quiescing_gate=$test_dir/quiescing-release
rm -f "$quiescing_gate" "$quiescing_gate.entered"
start_lifecycle_controller_with_admin_seam "$test_dir/plan-dormancy.json" \
  "lifecycle_quiescing_after_fence:wait-file=$quiescing_gate" \
  20 \
  --test-initial-idle-seconds 61
require_file "$quiescing_gate.entered" "$lifecycle_controller_pid" \
  "quiescing ingress seam"
admin_cmd lifecycle-describe --plan "$test_dir/plan-dormancy.json" \
  --queue jobs >"$test_dir/quiescing-before-publish.json"
jq -e '.effective_state == "quiescing"' \
  "$test_dir/quiescing-before-publish.json" >/dev/null ||
  fail "controller seam did not retain quiescing lifecycle state"
describe "$test_dir/plan-dormancy.json" | jq -e '
  .primary.messages == 0 and .consumer.present == true and
  .distributed_control.desired.ingress_paused == false and
  .distributed_control.desired.delivery_paused == true' >/dev/null ||
  fail "quiescing seam did not expose the exact retained-stream fence"

quiescing_processed_before=$(total_processed)
curl -fsS -X POST "http://127.0.0.1:$(runtime_port b)/enqueue-idempotent" \
  -H 'content-type: application/json' \
  --data '{"idempotencyKey":"iq008-quiescing","input":{"duringQuiescing":true}}' \
  >"$test_dir/quiescing-publish.json" \
  2>"$test_dir/quiescing-publish.err" &
quiescing_publish_pid=$!
quiescing_publish_durable=false
for attempt in $(seq 1 300); do
  if describe "$test_dir/plan-dormancy.json" | jq -e '
    .primary.messages == 1 and
    .distributed_control.desired.delivery_paused == true' >/dev/null 2>&1; then
    quiescing_publish_durable=true
    break
  fi
  kill -0 "$quiescing_publish_pid" 2>/dev/null ||
    fail "quiescing publish returned before the final idle recheck"
  sleep 0.05
done
[ "$quiescing_publish_durable" = true ] ||
  fail "publish during quiescing did not become durable behind the fence"
kill -0 "$quiescing_publish_pid" 2>/dev/null ||
  fail "publish during quiescing reported success before lifecycle recovery"
: >"$quiescing_gate"
wait "$quiescing_publish_pid" ||
  fail "durable quiescing publish did not complete after dormancy aborted"
jq -e '.accepted == true' "$test_dir/quiescing-publish.json" >/dev/null ||
  fail "quiescing publish did not return explicit success"
wait_lifecycle_state "$test_dir/plan-dormancy.json" active ||
  fail "new ingress did not abort quiescence back to active"
for attempt in $(seq 1 600); do
  [ "$(total_processed)" -eq $((quiescing_processed_before + 1)) ] && break
  sleep 0.05
done
[ "$(total_processed)" -eq $((quiescing_processed_before + 1)) ] ||
  fail "publish during quiescing did not settle exactly once"
describe "$test_dir/plan-dormancy.json" | jq -e '
  .primary.messages == 0 and .consumer.present == true and
  .distributed_control.desired.delivery_paused == false' >/dev/null ||
  fail "quiescing abort did not restore exact active materialization"
stop_lifecycle_controller
evidence "publish during quiescing landed durably, aborted dormancy, and settled exactly once"

start_lifecycle_controller "$test_dir/plan-dormancy.json" \
  --test-initial-idle-seconds 61
wait_lifecycle_state "$test_dir/plan-dormancy.json" dormant ||
  fail "idle proof did not dematerialize the consumer"
dormant_one=$(admin_cmd lifecycle-describe --plan "$test_dir/plan-dormancy.json" \
  --queue jobs | jq -er '.record.generation')
describe "$test_dir/plan-dormancy.json" | jq -e '
  .primary.messages == 0 and .consumer.present == false and
  .distributed_control.desired.delivery_paused == true and
  (.distributed_control.operation_id | startswith("dormancy-pause-"))' \
  >/dev/null || fail "dormant postcondition did not retain only the empty stream"
evidence "consumer dormancy fenced every runtime, deleted the consumer, and retained the stream"

# Stop the controller so the first wake-up publish cannot race consumer
# recreation. JetStream must retain the message while the binding call remains
# blocked; a restarted controller then recovers the missed hint by polling the
# durable backlog and only its validated activation releases publish success.
stop_lifecycle_controller
processed_before=$(total_processed)
curl -fsS -X POST "http://127.0.0.1:$(runtime_port b)/enqueue" \
  -H 'content-type: application/json' --data '{"dormancyCycle":1}' \
  >"$test_dir/dormancy-first-publish.json" \
  2>"$test_dir/dormancy-first-publish.err" &
first_publish_pid=$!
first_publish_durable=false
for attempt in $(seq 1 200); do
  if describe "$test_dir/plan-dormancy.json" | jq -e '
    .primary.messages == 1 and .consumer.present == false and
    .distributed_control.desired.delivery_paused == true' >/dev/null 2>&1; then
    first_publish_durable=true
    break
  fi
  kill -0 "$first_publish_pid" 2>/dev/null ||
    fail "first dormant publish returned before consumer materialization"
  sleep 0.05
done
[ "$first_publish_durable" = true ] ||
  fail "first dormant publish was not durable before consumer recreation"
kill -0 "$first_publish_pid" 2>/dev/null ||
  fail "publisher barrier reported success before consumer materialization"
first_hint_sent=false
for attempt in $(seq 1 100); do
  if queue_status b | jq -e '
    .activation_hints["jobs:sent"] >= 1' >/dev/null 2>&1; then
    first_hint_sent=true
    break
  fi
  kill -0 "$first_publish_pid" 2>/dev/null ||
    fail "first dormant publish returned before activation hint observation"
  sleep 0.05
done
[ "$first_hint_sent" = true ] ||
  fail "runtime did not emit a post-ACK activation hint"
start_lifecycle_controller "$test_dir/plan-dormancy.json"
wait_lifecycle_state "$test_dir/plan-dormancy.json" active ||
  fail "restarted controller did not activate from durable backlog"
wait "$first_publish_pid" ||
  fail "first dormant publish did not return success after materialization"
for attempt in $(seq 1 600); do
  [ "$(total_processed)" -eq $((processed_before + 1)) ] && break
  sleep 0.05
done
[ "$(total_processed)" -eq $((processed_before + 1)) ] ||
  fail "first dormant publish did not settle exactly once after activation"
evidence "first wake-up publish was durable, blocked until recreation, and polling recovered a missed hint"

# A second complete cycle keeps the controller online and starts 100 binding
# calls together. The per-process barrier must elect one hint leader while the
# lifecycle CAS elects one controller materializer. Every first publish loses
# its first ACK response, so exact accounting also proves that each event ID
# survives the retry unchanged.
stop_lifecycle_controller
stop_runtime b TERM
sleep "$(awk "BEGIN { print ($lease_ttl_ms + 1000) / 1000 }")"
start_runtime b dqc-concurrent artifact-b "$new_user" "$new_password" \
  'publisher_ack_after_persist:jobs:0:lost-response' on authoritative true \
  180000 8 || fail "concurrent publisher runtime did not start"
start_lifecycle_controller "$test_dir/plan-dormancy.json" \
  --test-initial-idle-seconds 61
wait_lifecycle_state "$test_dir/plan-dormancy.json" dormant ||
  fail "second idle cycle did not become dormant"
dormant_two=$(admin_cmd lifecycle-describe --plan "$test_dir/plan-dormancy.json" \
  --queue jobs | jq -er '.record.generation')
[ "$dormant_two" -eq $((dormant_one + 2)) ] ||
  fail "repeated idle/wake cycle did not advance lifecycle generation exactly"
hint_before=$(queue_status b | jq -r '.activation_hints["jobs:sent"] // 0')
leader_before=$(queue_status b | jq -r '.materialization_barriers["jobs:leader"] // 0')
concurrent_sequence_before=$(describe "$test_dir/plan-dormancy.json" |
  jq -er '.primary.last_sequence')
concurrent_pids=
for index in $(seq 1 100); do
  curl -fsS -X POST "http://127.0.0.1:$(runtime_port b)/enqueue-idempotent" \
    -H 'content-type: application/json' \
    --data "{\"idempotencyKey\":\"iq005-$index\",\"input\":{\"dormancyCycle\":2,\"index\":$index}}" \
    >"$test_dir/dormancy-concurrent-$index.json" \
    2>"$test_dir/dormancy-concurrent-$index.err" &
  concurrent_pids="$concurrent_pids $!"
done
for pid in $concurrent_pids; do
  wait "$pid" || fail "one of 100 concurrent first publishes failed"
done
wait_lifecycle_state "$test_dir/plan-dormancy.json" active ||
  fail "concurrent activation hints did not wake the second dormant cycle"
concurrent_drained=false
for attempt in $(seq 1 1200); do
  describe "$test_dir/plan-dormancy.json" \
    >"$test_dir/dormancy-concurrent-drained.json"
  if jq -e '.primary.messages == 0 and .consumer.present == true and
    .consumer.pending == 0 and .consumer.ack_pending == 0' \
    "$test_dir/dormancy-concurrent-drained.json" >/dev/null; then
    concurrent_drained=true
    break
  fi
  sleep 0.05
done
[ "$concurrent_drained" = true ] ||
  fail "100 retrying first publishes did not drain after activation"
concurrent_sequence_after=$(jq -er '.primary.last_sequence' \
  "$test_dir/dormancy-concurrent-drained.json")
[ "$concurrent_sequence_after" -eq $((concurrent_sequence_before + 100)) ] ||
  fail "100 retrying first publishes persisted $((concurrent_sequence_after - concurrent_sequence_before)) stream messages instead of 100"
active_two=$(admin_cmd lifecycle-describe --plan "$test_dir/plan-dormancy.json" \
  --queue jobs | jq -er '.record.generation')
[ "$active_two" -eq $((dormant_two + 1)) ] ||
  fail "concurrent wake elected more than one lifecycle materializer"
queue_status b | jq -e \
  --argjson hintBefore "$hint_before" --argjson leaderBefore "$leader_before" '
    (.activation_hints["jobs:sent"] - $hintBefore) == 1 and
    (.materialization_barriers["jobs:leader"] - $leaderBefore) == 1 and
    (.materialization_barriers["jobs:coalesced"] // 0) >= 1' >/dev/null ||
  fail "100 concurrent first publishes did not coalesce behind one local materializer"
evidence "100 concurrent first publishes used one materializer, stable retry IDs, and exact accounting"

# A short-deadline runtime must report failure while the controller is absent;
# it may never turn an already durable but not-yet-materialized publish into a
# false success. Retrying the explicit event ID stays deduplicated, and polling
# later activates and drains exactly one message.
stop_lifecycle_controller
start_lifecycle_controller "$test_dir/plan-dormancy.json" \
  --test-initial-idle-seconds 61
wait_lifecycle_state "$test_dir/plan-dormancy.json" dormant ||
  fail "timeout fixture did not become dormant"
stop_lifecycle_controller
stop_runtime b TERM
sleep "$(awk "BEGIN { print ($lease_ttl_ms + 1000) / 1000 }")"
start_runtime b dqc-timeout artifact-b "$new_user" "$new_password" \
  '' on authoritative true 500 4 || fail "short-deadline runtime did not start"
timeout_sequence_before=$(describe "$test_dir/plan-dormancy.json" |
  jq -er '.primary.last_sequence')
for attempt in 1 2; do
  timeout_status=$(curl -sS -o "$test_dir/dormancy-timeout-$attempt.json" \
    -w '%{http_code}' -X POST \
    "http://127.0.0.1:$(runtime_port b)/enqueue-idempotent" \
    -H 'content-type: application/json' \
    --data '{"idempotencyKey":"iq005-timeout","input":{"dormancyCycle":3}}')
  [ "$timeout_status" -eq 503 ] ||
    fail "materialization timeout returned HTTP $timeout_status instead of failure"
  jq -e '.accepted == false and .code == "QUEUE_TIMEOUT" and .retryable == true' \
    "$test_dir/dormancy-timeout-$attempt.json" >/dev/null ||
    fail "materialization timeout was not surfaced as QueueError failure"
done
describe "$test_dir/plan-dormancy.json" \
  >"$test_dir/dormancy-timeout-durable.json"
jq -e --argjson before "$timeout_sequence_before" '
  .primary.messages == 1 and .primary.last_sequence == ($before + 1) and
  .consumer.present == false' "$test_dir/dormancy-timeout-durable.json" >/dev/null ||
  fail "timed-out explicit retries bypassed deduplication or consumer dormancy"
queue_status b | jq -e '
  .materialization_barriers["jobs:timeout"] >= 2' >/dev/null ||
  fail "materialization deadline failures were not observable"
start_lifecycle_controller "$test_dir/plan-dormancy.json"
wait_lifecycle_state "$test_dir/plan-dormancy.json" active ||
  fail "polling did not recover the timed-out durable publish"
curl -fsS -X POST "http://127.0.0.1:$(runtime_port b)/enqueue-idempotent" \
  -H 'content-type: application/json' \
  --data '{"idempotencyKey":"iq005-timeout","input":{"dormancyCycle":3}}' \
  >"$test_dir/dormancy-timeout-retry.json"
timeout_drained=false
for attempt in $(seq 1 600); do
  describe "$test_dir/plan-dormancy.json" \
    >"$test_dir/dormancy-timeout-drained.json"
  if jq -e '.primary.messages == 0 and .consumer.present == true and
    .consumer.pending == 0 and .consumer.ack_pending == 0' \
    "$test_dir/dormancy-timeout-drained.json" >/dev/null; then
    timeout_drained=true
    break
  fi
  sleep 0.05
done
[ "$timeout_drained" = true ] ||
  fail "timed-out publish retry did not settle exactly once"
jq -e --argjson before "$timeout_sequence_before" '
  .primary.last_sequence == ($before + 1)' \
  "$test_dir/dormancy-timeout-drained.json" >/dev/null ||
  fail "timed-out publish retry persisted more than one stream message"
evidence "materialization timeout failed explicitly and a stable event ID prevented false success or duplication"

# The rollback does not rewrite policy or masquerade as a plan change. It
# reconciles every dormant queue to an exact consumer and unpaused fleet while
# the opt-in plan remains otherwise unchanged.
stop_lifecycle_controller
start_lifecycle_controller "$test_dir/plan-dormancy.json" \
  --test-initial-idle-seconds 61
wait_lifecycle_state "$test_dir/plan-dormancy.json" dormant ||
  fail "rollback fixture did not reach dormant"
stop_lifecycle_controller
admin_cmd lifecycle-controller --plan "$test_dir/plan-dormancy.json" \
  --poll-seconds 1 --timeout-seconds 20 --once --always-active \
  >"$test_dir/dormancy-rollback.json"
jq -e 'any(.[]; .from == "activating" and .to == "active" and
  .reason == "always_active_rollback")' "$test_dir/dormancy-rollback.json" \
  >/dev/null || fail "always-active rollback did not report activation evidence"
wait_lifecycle_state "$test_dir/plan-dormancy.json" active ||
  fail "always-active rollback did not restore lifecycle state"
describe "$test_dir/plan-dormancy.json" | jq -e '
  .consumer.present == true and
  .distributed_control.desired.delivery_paused == false' >/dev/null ||
  fail "always-active rollback did not restore the exact consumer and fleet delivery"
evidence "always-active rollback rematerialized every opted queue without changing its plan"

# IQ-006: an absent stream has no durable backlog from which a controller can
# infer a missed wake. Reconcile an archive-only policy, create a verified S3
# archive, delete every queue resource, and keep the controller offline while
# 100 publishers enter the pre-publish barrier. An operator pause remains
# authoritative: it must fail explicitly and emit no activation request until
# the exact authoritative tuple is resumed.
stop_runtime b TERM
stop_runtime c TERM
sleep "$(awk "BEGIN { print ($lease_ttl_ms + 1000) / 1000 }")"
admin_cmd reconcile --plan "$test_dir/plan-hibernation.json" \
  >"$test_dir/hibernation-reconcile.json"
# The example Worker's /processed oracle is intentionally isolate-local. Keep
# this exact-handler-count proof on one isolate. The preceding eight-isolate
# dormant case independently proves local waiter coalescing.
start_runtime b dqc-hibernation artifact-b "$new_user" "$new_password" \
  'publisher_ack_after_persist:jobs:0:lost-response' on authoritative archive \
  180000 1 || fail "hibernation publisher runtime did not start"

admin_cmd pause --plan "$test_dir/plan-hibernation.json" --queue jobs \
  --timeout-seconds 20 >"$test_dir/hibernation-pause.json"
describe "$test_dir/plan-hibernation.json" \
  >"$test_dir/hibernation-paused-description.json"
jq -e '.primary.messages == 0 and .consumer.ack_pending == 0 and
  .distributed_control.desired.ingress_paused == true and
  .distributed_control.desired.delivery_paused == true' \
  "$test_dir/hibernation-paused-description.json" >/dev/null ||
  fail "hibernation fixture was not empty and fleet-fenced"

wake_archive="s3://$bucket/hibernated-wake-r$replicas"
admin_cmd archive --plan "$test_dir/plan-hibernation.json" --queue jobs \
  --output "$wake_archive" --execute >"$test_dir/hibernation-archive.json"
jq -e '.executed and .manifest_sha256 != null' \
  "$test_dir/hibernation-archive.json" >/dev/null ||
  fail "hibernation fixture did not produce a verified S3 archive"
wake_manifest=$("$mc_bin" cat \
  "celld-dqc/$bucket/hibernated-wake-r$replicas/manifest.json") ||
  fail "hibernation archive manifest was not readable"
wake_sequence_before=$(printf '%s' "$wake_manifest" |
  jq -er '.primary.state.last_seq') ||
  fail "hibernation archive manifest omitted primary.state.last_seq"
wake_delete_dry=$(admin_cmd delete --plan "$test_dir/plan-hibernation.json" \
  --queue jobs --dlq delete)
wake_delete_token=$(printf '%s' "$wake_delete_dry" | jq -er '.confirmation_token')
admin_cmd delete --plan "$test_dir/plan-hibernation.json" --queue jobs \
  --dlq delete --generation dqc-hibernation --confirm "$wake_delete_token" \
  --execute >"$test_dir/hibernation-delete.json"
jq -e '.deleted and (.remaining_resources | length == 0)' \
  "$test_dir/hibernation-delete.json" >/dev/null ||
  fail "hibernation delete did not prove every queue resource absent"
admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation.json" \
  --queue jobs >"$test_dir/hibernation-state.json"
jq -e '.effective_state == "hibernated" and
  .operation.record.kind == "delete" and .operation.record.phase == "complete"' \
  "$test_dir/hibernation-state.json" >/dev/null ||
  fail "verified deletion did not commit the hibernated lifecycle boundary"
hibernated_generation=$(jq -er '.record.generation' "$test_dir/hibernation-state.json")

paused_hint_before=$(queue_status b | jq -r '.activation_hints["jobs:sent"] // 0')
paused_status=$(curl -sS -o "$test_dir/hibernation-paused-publish.json" \
  -w '%{http_code}' -X POST \
  "http://127.0.0.1:$(runtime_port b)/enqueue-idempotent" \
  -H 'content-type: application/json' \
  --data '{"idempotencyKey":"iq006-paused","input":{"hibernated":true}}')
[ "$paused_status" -eq 503 ] ||
  fail "operator-paused hibernated publish returned HTTP $paused_status"
jq -e '.accepted == false and .code == "QUEUE_PAUSED" and .retryable == true' \
  "$test_dir/hibernation-paused-publish.json" >/dev/null ||
  fail "operator pause was not preserved at the hibernated publisher boundary"
paused_hint_after=$(queue_status b | jq -r '.activation_hints["jobs:sent"] // 0')
[ "$paused_hint_after" -eq "$paused_hint_before" ] ||
  fail "operator-paused publisher emitted an unauthorized activation request"
admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation.json" \
  --queue jobs | jq -e '.effective_state == "hibernated"' >/dev/null ||
  fail "operator-paused publish changed hibernated lifecycle state"
evidence "hibernated publisher preserved an operator pause and emitted no wake request"

# The explicit resume is a policy decision, not a publisher bypass. Keep the
# controller offline long enough to prove that every caller is still waiting
# while the stream is absent. Materialization requests are heartbeat-like:
# Core NATS acceptance alone cannot prove that a controller observed one.
admin_cmd resume --plan "$test_dir/plan-hibernation.json" --queue jobs \
  --timeout-seconds 20 >"$test_dir/hibernation-resume-policy.json"
for attempt in $(seq 1 400); do
  if queue_status b | jq -e '.pause.jobs.ingress == false and
    .pause.jobs.delivery == false' >/dev/null 2>&1; then
    break
  fi
  sleep 0.05
done
queue_status b | jq -e '.pause.jobs.ingress == false and
  .pause.jobs.delivery == false' >/dev/null ||
  fail "explicit hibernation wake policy did not converge at the runtime"

wake_hint_before=$(queue_status b | jq -r '.activation_hints["jobs:sent"] // 0')
wake_leader_before=$(queue_status b | jq -r '.materialization_barriers["jobs:leader"] // 0')
wake_processed_before=$(total_processed)
wake_pids=
for index in $(seq 1 100); do
  curl -fsS -X POST \
    "http://127.0.0.1:$(runtime_port b)/enqueue-idempotent" \
    -H 'content-type: application/json' \
    --data "{\"idempotencyKey\":\"iq006-$index\",\"input\":{\"hibernated\":true,\"index\":$index}}" \
    >"$test_dir/hibernation-publish-$index.json" \
    2>"$test_dir/hibernation-publish-$index.err" &
  wake_pids="$wake_pids $!"
done
wake_barrier_observed=false
for attempt in $(seq 1 400); do
  if queue_status b | jq -e \
    --argjson hints "$wake_hint_before" --argjson leaders "$wake_leader_before" '
      (.activation_hints["jobs:sent"] // 0) > $hints and
      (.materialization_barriers["jobs:leader"] // 0) == ($leaders + 1)' \
      >/dev/null 2>&1; then
    wake_barrier_observed=true
    break
  fi
  sleep 0.05
done
[ "$wake_barrier_observed" = true ] ||
  fail "hibernated publishers did not elect one hinting barrier leader"
for pid in $wake_pids; do
  kill -0 "$pid" 2>/dev/null ||
    fail "a hibernated publish returned while every queue stream was absent"
done
admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation.json" \
  --queue jobs | jq -e '.effective_state == "hibernated"' >/dev/null ||
  fail "an offline controller unexpectedly changed hibernated state"

# Lose S3 after the controller has validated the bucket connection but before
# it reads the immutable manifest. A dependency error is not corruption: the
# same planned restore must remain hibernated and resumable after lease expiry.
restore_s3_gate=$test_dir/restore-s3-validation-release
rm -f "$restore_s3_gate" "$restore_s3_gate.entered"
curl -fsS -X POST "http://127.0.0.1:$s3_proxy_control_port/fault" \
  -H 'content-type: application/json' \
  --data '{"severed":false,"blackhole":false,"delayMs":0,"dropEvery":0,"closeExisting":true}' \
  >/dev/null
CELLD_DQC_CONTROLLER_S3_ENDPOINT="http://127.0.0.1:$s3_proxy_port" \
  start_lifecycle_controller_with_admin_seam \
  "$test_dir/plan-hibernation.json" \
  "restore_after_archive_open:wait-file=$restore_s3_gate" 1
require_file "$restore_s3_gate.entered" "$lifecycle_controller_pid" \
  "restore S3 validation seam"
curl -fsS -X POST "http://127.0.0.1:$s3_proxy_control_port/fault" \
  -H 'content-type: application/json' \
  --data '{"severed":true,"closeExisting":true}' >/dev/null
: >"$restore_s3_gate"
restore_s3_deferred=false
for attempt in $(seq 1 800); do
  if admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation.json" \
    --queue jobs >"$test_dir/hibernation-restore-s3-outage.json" 2>/dev/null &&
    jq -e '.effective_state == "hibernated" and
      .operation.record_status == "valid" and
      .operation.record.kind == "restore" and
      .operation.record.phase == "planned" and
      .operation.record.lease.generation == 1' \
      "$test_dir/hibernation-restore-s3-outage.json" >/dev/null 2>&1; then
    restore_s3_deferred=true
    break
  fi
  kill -0 "$lifecycle_controller_pid" 2>/dev/null ||
    fail "lifecycle controller stopped during the restore S3 outage"
  sleep 0.05
done
[ "$restore_s3_deferred" = true ] ||
  fail "S3 validation outage did not leave one resumable planned restore"
wake_restore_operation_id=$(jq -er '.operation.record.operation_id' \
  "$test_dir/hibernation-restore-s3-outage.json")
for pid in $wake_pids; do
  kill -0 "$pid" 2>/dev/null ||
    fail "hibernated publish escaped while restore validation lacked S3"
done
stop_lifecycle_controller
curl -fsS -X POST "http://127.0.0.1:$s3_proxy_control_port/fault" \
  -H 'content-type: application/json' \
  --data '{"severed":false,"blackhole":false,"delayMs":0,"dropEvery":0,"closeExisting":true}' \
  >/dev/null
sleep 1.1
evidence "S3 loss during restore validation stayed hibernated and resumable instead of sealing false corruption"

restore_fail_phase=archive_verified
[ "$replicas" -eq 3 ] && restore_fail_phase=primary_restored
start_lifecycle_controller_with_hibernation_failpoint \
  "$test_dir/plan-hibernation.json" "$restore_fail_phase"
wake_restore_deferred=false
for attempt in $(seq 1 400); do
  if admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation.json" \
    --queue jobs >"$test_dir/hibernation-restore-deferred.json" 2>/dev/null &&
    jq -e --arg phase "$restore_fail_phase" '
      (.effective_state == "hibernated" or .effective_state == "activating") and
      .operation.record_status == "valid" and
      .operation.record.kind == "restore" and
      .operation.record.phase == $phase and
      .operation.record.lease.generation >= 2' \
      "$test_dir/hibernation-restore-deferred.json" >/dev/null 2>&1; then
    wake_restore_deferred=true
    break
  fi
  sleep 0.05
done
[ "$wake_restore_deferred" = true ] ||
  fail "controller restore did not persist its injected transient boundary"
jq -e --arg operation_id "$wake_restore_operation_id" '
  .operation.record.operation_id == $operation_id' \
  "$test_dir/hibernation-restore-deferred.json" >/dev/null ||
  fail "S3 recovery replaced the planned restore operation ID"
for pid in $wake_pids; do
  kill -0 "$pid" 2>/dev/null ||
    fail "hibernated publish escaped during the deferred restore lease"
done

restore_lost_index=
if [ "$replicas" -eq 3 ]; then
  # The primary exists at this durable boundary, while the DLQ and final
  # materialization proof do not. Kill its Raft leader, require replacement
  # election, then let a new controller lease resume the same restore.
  stop_lifecycle_controller
  primary_stream=$(jq -er '.resources[0].primary.name' \
    "$test_dir/plan-hibernation.json")
  restore_lost_leader=$(curl -fsS \
    "http://127.0.0.1:$nats_monitor_port/jsz?streams=true&config=true" |
    jq -er --arg stream "$primary_stream" '
      [.account_details[].stream_detail[]? | select(.name == $stream)][0].cluster.leader')
  case "$restore_lost_leader" in
    nats-1) restore_lost_index=1; restore_lost_pid=$nats_pid_1; nats_pid_1= ;;
    nats-2) restore_lost_index=2; restore_lost_pid=$nats_pid_2; nats_pid_2= ;;
    nats-3) restore_lost_index=3; restore_lost_pid=$nats_pid_3; nats_pid_3= ;;
    *) fail "could not identify restored primary leader: $restore_lost_leader" ;;
  esac
  kill -9 "$restore_lost_pid"
  wait "$restore_lost_pid" 2>/dev/null || true
  restore_new_leader=
  for attempt in $(seq 1 600); do
    for index in 1 2 3; do
      [ "$index" -eq "$restore_lost_index" ] && continue
      state=$(curl -fsS \
        "http://127.0.0.1:$((nats_monitor_port + index - 1))/jsz?streams=true&config=true" \
        2>/dev/null || true)
      restore_new_leader=$(printf '%s' "$state" | jq -r --arg stream "$primary_stream" '
        [.account_details[].stream_detail[]? | select(.name == $stream)][0].cluster.leader // ""' \
        2>/dev/null || true)
      [ -n "$restore_new_leader" ] &&
        [ "$restore_new_leader" != "$restore_lost_leader" ] && break 2
    done
    sleep 0.05
  done
  [ -n "$restore_new_leader" ] &&
    [ "$restore_new_leader" != "$restore_lost_leader" ] ||
    fail "restored primary did not elect a replacement leader"
  sleep 1.1
  start_lifecycle_controller "$test_dir/plan-hibernation.json"
fi
for pid in $wake_pids; do
  wait "$pid" || fail "one of 100 hibernated publishes failed after restoration"
done
for index in $(seq 1 100); do
  jq -e '.accepted == true' "$test_dir/hibernation-publish-$index.json" \
    >/dev/null || fail "hibernated publish $index did not report explicit success"
done
wait_lifecycle_state "$test_dir/plan-hibernation.json" active ||
  fail "publisher materialization requests did not restore hibernated resources"
if [ "$replicas" -eq 3 ]; then
  start_nats_node "$restore_lost_index"
  for attempt in $(seq 1 400); do
    grep -q "Server is ready" "$test_dir/nats-$restore_lost_index.log" \
      2>/dev/null && break
    sleep 0.05
  done
  grep -q "Server is ready" "$test_dir/nats-$restore_lost_index.log" ||
    fail "restore leader replica did not restart from disk"
  wait_r3_resources || fail "restored hibernation resources did not converge in R3"
  evidence "primary leader loss during restore elected a replacement and resumed the same operation"
fi
wake_drained=false
for attempt in $(seq 1 1200); do
  describe "$test_dir/plan-hibernation.json" \
    >"$test_dir/hibernation-restored-description.json"
  if jq -e '.primary.messages == 0 and .consumer.present == true and
    .consumer.pending == 0 and .consumer.ack_pending == 0' \
    "$test_dir/hibernation-restored-description.json" >/dev/null; then
    wake_drained=true
    break
  fi
  sleep 0.05
done
[ "$wake_drained" = true ] ||
  fail "restored hibernation publishers did not drain exact resources"
wake_sequence_after=$(jq -er '.primary.last_sequence' \
  "$test_dir/hibernation-restored-description.json")
[ "$wake_sequence_after" -eq $((wake_sequence_before + 100)) ] ||
  fail "100 hibernated publishers persisted $((wake_sequence_after - wake_sequence_before)) messages"
[ "$(total_processed)" -eq $((wake_processed_before + 100)) ] ||
  fail "restored hibernation delivery did not process exactly 100 messages"
admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation.json" \
  --queue jobs >"$test_dir/hibernation-restored-state.json"
jq -e --argjson generation "$hibernated_generation" \
  --arg operation_id "$wake_restore_operation_id" '
  .effective_state == "active" and .record.generation == ($generation + 1) and
  .record.archive == null and
  .operation.record_status == "valid" and
  .operation.record.kind == "restore" and
  .operation.record.phase == "complete" and
  .operation.record.operation_id == $operation_id' \
  "$test_dir/hibernation-restored-state.json" >/dev/null ||
  fail "hibernated wake did not use one completed durable restore generation"
queue_status b >"$test_dir/hibernation-runtime-status.json" ||
  fail "hibernation runtime status was unavailable after restore"
jq -e --argjson leaders "$wake_leader_before" '
    (.materialization_barriers["jobs:leader"] // 0) == ($leaders + 1)' \
  "$test_dir/hibernation-runtime-status.json" >/dev/null ||
  fail "100 hibernated publishers elected more than one local restore leader"
evidence "100 hibernated publishers waited absent-stream-safe, restored once, and settled exactly once"

# IQ-008 configuration boundary: create another valid hibernated generation,
# then reconcile a changed resource/lifecycle policy. Reconcile must create the
# desired resources first, advance the catalog generation and digest, discard
# the old archive pointer, and remain repair_required until an operator supplies
# the exact describe-derived guard and explicit confirmation.
stop_lifecycle_controller
admin_cmd pause --plan "$test_dir/plan-hibernation.json" --queue jobs \
  --timeout-seconds 20 >"$test_dir/config-change-pause.json"
config_archive="s3://$bucket/config-change-r$replicas"
admin_cmd archive --plan "$test_dir/plan-hibernation.json" --queue jobs \
  --output "$config_archive" --execute >"$test_dir/config-change-archive.json"
config_delete_dry=$(admin_cmd delete --plan "$test_dir/plan-hibernation.json" \
  --queue jobs --dlq delete)
config_delete_token=$(printf '%s' "$config_delete_dry" | jq -er '.confirmation_token')
admin_cmd delete --plan "$test_dir/plan-hibernation.json" --queue jobs \
  --dlq delete --generation dqc-hibernation --confirm "$config_delete_token" \
  --execute >"$test_dir/config-change-delete.json"
admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation.json" \
  --queue jobs >"$test_dir/config-change-hibernated.json"
config_hibernated_generation=$(jq -er '.record.generation' \
  "$test_dir/config-change-hibernated.json")
config_old_digest=$(jq -er '.record.config_digest' \
  "$test_dir/config-change-hibernated.json")
jq -e '.effective_state == "hibernated" and .record.archive != null and
  .operation.record.kind == "delete" and .operation.record.phase == "complete"' \
  "$test_dir/config-change-hibernated.json" >/dev/null ||
  fail "configuration-change fixture did not reach a sealed hibernated generation"

stop_runtime b TERM
admin_cmd reconcile --plan "$test_dir/plan-hibernation-v2.json" \
  >"$test_dir/config-change-reconcile.json"
admin_cmd diff --plan "$test_dir/plan-hibernation-v2.json" \
  >"$test_dir/config-change-diff.json"
jq -e '.ok and (.changes | length == 0)' "$test_dir/config-change-diff.json" \
  >/dev/null || fail "changed hibernation plan was not materialized exactly"
admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation-v2.json" \
  --queue jobs >"$test_dir/config-change-repair-required.json"
jq -e --argjson generation "$config_hibernated_generation" \
  --arg oldDigest "$config_old_digest" '
    .record_status == "valid" and .effective_state == "repair_required" and
    .repairable == true and .matches_desired_config == true and
    .record.generation == ($generation + 1) and
    .record.plan_generation == "dqc-hibernation-v2" and
    .record.config_digest != $oldDigest and .record.archive == null and
    .record.repair.reason == "desired_config_changed_outside_active_state" and
    .operation.record.config_digest == $oldDigest and
    .repair_guard.expected_config_digest == .record.config_digest' \
  "$test_dir/config-change-repair-required.json" >/dev/null ||
  fail "hibernated configuration change did not invalidate its archive and fail closed"
config_repair_revision=$(jq -er '.repair_guard.expected_revision' \
  "$test_dir/config-change-repair-required.json")
config_repair_generation=$(jq -er '.repair_guard.expected_generation' \
  "$test_dir/config-change-repair-required.json")
config_repair_digest=$(jq -er '.repair_guard.expected_config_digest' \
  "$test_dir/config-change-repair-required.json")
if admin_cmd lifecycle-repair --plan "$test_dir/plan-hibernation-v2.json" \
  --queue jobs --expected-revision "$config_repair_revision" \
  --expected-generation "$config_repair_generation" \
  --expected-config-digest "$config_repair_digest" \
  >"$test_dir/config-change-unconfirmed-repair.log" 2>&1; then
  fail "hibernated configuration change activated without explicit repair confirmation"
fi
grep -F -- '--confirm-repair-required' \
  "$test_dir/config-change-unconfirmed-repair.log" >/dev/null ||
  fail "unconfirmed configuration repair did not report its explicit guard"
admin_cmd lifecycle-repair --plan "$test_dir/plan-hibernation-v2.json" \
  --queue jobs --expected-revision "$config_repair_revision" \
  --expected-generation "$config_repair_generation" \
  --expected-config-digest "$config_repair_digest" --confirm-repair-required \
  >"$test_dir/config-change-repaired.json"
jq -e --argjson generation "$config_hibernated_generation" \
  --arg digest "$config_repair_digest" '
    .action == "queue_lifecycle_repair" and .state == "active" and
    .previous_generation == ($generation + 1) and
    .generation == ($generation + 2) and .config_digest == $digest' \
  "$test_dir/config-change-repaired.json" >/dev/null ||
  fail "guarded configuration repair returned incorrect active evidence"
config_runtime_policies=$(jq -c . "$test_dir/policies-hibernation-v2.json")
CELLD_DQC_RUNTIME_DEPLOYMENT_GENERATION=dqc-hibernation-v2 \
CELLD_DQC_RUNTIME_POLICIES="$config_runtime_policies" \
  start_runtime b dqc-hibernation artifact-b "$new_user" "$new_password" \
  'publisher_ack_after_persist:jobs:0:lost-response' on authoritative archive \
  180000 1 || fail "changed-policy hibernation runtime did not start"
admin_cmd resume --plan "$test_dir/plan-hibernation-v2.json" --queue jobs \
  --timeout-seconds 20 >"$test_dir/config-change-resume.json"
evidence "hibernated configuration change advanced generation and digest, invalidated the old archive, materialized desired resources, and required an exact repair guard"

# Corrupt the current operation while lifecycle state is activating and the
# primary stream is still absent. Inspection must expose repair evidence,
# mutation must refuse to resume, and the publisher must remain fail-closed.
stop_lifecycle_controller
admin_cmd pause --plan "$test_dir/plan-hibernation-v2.json" --queue jobs \
  --timeout-seconds 20 >"$test_dir/operation-corruption-pause.json"
corrupt_archive="s3://$bucket/operation-corruption-r$replicas"
admin_cmd archive --plan "$test_dir/plan-hibernation-v2.json" --queue jobs \
  --output "$corrupt_archive" --execute \
  >"$test_dir/operation-corruption-archive.json"
corrupt_delete_dry=$(admin_cmd delete --plan "$test_dir/plan-hibernation-v2.json" \
  --queue jobs --dlq delete)
corrupt_delete_token=$(printf '%s' "$corrupt_delete_dry" | jq -er '.confirmation_token')
admin_cmd delete --plan "$test_dir/plan-hibernation-v2.json" --queue jobs \
  --dlq delete --generation dqc-hibernation-v2 --confirm "$corrupt_delete_token" \
  --execute >"$test_dir/operation-corruption-delete.json"
admin_cmd resume --plan "$test_dir/plan-hibernation-v2.json" --queue jobs \
  --timeout-seconds 20 >"$test_dir/operation-corruption-resume-policy.json"
if admin_cmd_fail_after_hibernation_phase lifecycle_claimed restore \
  --plan "$test_dir/plan-hibernation-v2.json" --queue jobs \
  --archive "$corrupt_archive" --operation-timeout-seconds 1 --execute \
  >"$test_dir/operation-corruption-restore.log" 2>&1; then
  fail "operation-corruption restore passed its lifecycle-claimed crash seam"
fi
grep -F 'injected queue hibernation crash after phase lifecycle_claimed' \
  "$test_dir/operation-corruption-restore.log" >/dev/null ||
  fail "operation-corruption fixture did not stop before stream restoration"
admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation-v2.json" \
  --queue jobs >"$test_dir/operation-before-corruption.json"
jq -e '.effective_state == "activating" and
  .operation.record_status == "valid" and
  .operation.record.kind == "restore" and
  .operation.record.phase == "lifecycle_claimed"' \
  "$test_dir/operation-before-corruption.json" >/dev/null ||
  fail "operation-corruption fixture did not retain its transitional fence"

operation_subject="\$KV.$control_bucket.lifecycle.$control_resource.operation"
publish_raw_nats "$operation_subject" '{"schema_version":1,"corrupt":true}'
operation_invalid=false
for attempt in $(seq 1 200); do
  if admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation-v2.json" \
    --queue jobs >"$test_dir/operation-corrupted.json" 2>/dev/null &&
    jq -e '.effective_state == "activating" and
      .operation.record_status == "invalid" and
      (.operation.repair_projection.invalid_record_sha256 | length == 64)' \
      "$test_dir/operation-corrupted.json" >/dev/null 2>&1; then
    operation_invalid=true
    break
  fi
  sleep 0.05
done
[ "$operation_invalid" = true ] ||
  fail "lifecycle-describe did not expose invalid durable-operation evidence"
if admin_cmd restore --plan "$test_dir/plan-hibernation-v2.json" --queue jobs \
  --archive "$corrupt_archive" --operation-timeout-seconds 1 --execute \
  >"$test_dir/operation-corrupted-resume.log" 2>&1; then
  fail "restore mutation resumed a corrupted durable operation"
fi
corrupt_publish_status=$(curl -sS \
  -o "$test_dir/operation-corrupted-publish.json" -w '%{http_code}' -X POST \
  "http://127.0.0.1:$(runtime_port b)/enqueue-idempotent" \
  -H 'content-type: application/json' \
  --data '{"idempotencyKey":"iq006-corrupt","input":{"corruptOperation":true}}')
[ "$corrupt_publish_status" -eq 503 ] ||
  fail "publisher returned HTTP $corrupt_publish_status for corrupted activating state"
jq -e '.accepted == false and
  (.code == "QUEUE_UNAVAILABLE" or .code == "QUEUE_CONFIGURATION")' \
  "$test_dir/operation-corrupted-publish.json" >/dev/null ||
  fail "publisher did not fail explicitly behind corrupted activating state"
admin_cmd lifecycle-describe --plan "$test_dir/plan-hibernation-v2.json" \
  --queue jobs | jq -e '.effective_state == "activating" and
    .operation.record_status == "invalid"' >/dev/null ||
  fail "corruption probe escaped the transitional lifecycle fence"
evidence "corrupted durable operation was visible, non-resumable, and publisher-fenced"

echo "Distributed queue-control R$replicas evidence suite succeeded."
