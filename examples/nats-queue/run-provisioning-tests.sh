#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
nats_bin=${NATS_SERVER_BIN:-nats-server}
test_dir=$(mktemp -d)
nats_port=${CELLD_PROVISIONING_NATS_PORT:-14622}
base_http_port=${CELLD_PROVISIONING_PORT:-19087}
nats_pid=
pids=

cleanup() {
  for pid in $pids; do kill "$pid" 2>/dev/null || true; done
  for pid in $pids; do wait "$pid" 2>/dev/null || true; done
  if [ -n "$nats_pid" ]; then kill "$nats_pid" 2>/dev/null || true; fi
  if [ -n "$nats_pid" ]; then wait "$nats_pid" 2>/dev/null || true; fi
  if [ "${CELLD_KEEP_TEST_DIR:-0}" = 1 ]; then
    echo "Preserved provisioning test directory: $test_dir" >&2
  else
    rm -rf -- "$test_dir"
  fi
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  for log in "$test_dir"/*.log; do
    [ -f "$log" ] && sed -n '1,200p' "$log" >&2 || true
  done
  exit 1
}

wait_ready() {
  port=$1
  pid=$2
  for attempt in $(seq 1 300); do
    curl -fsS "http://127.0.0.1:$port/__celld/ready" >/dev/null 2>&1 && return 0
    kill -0 "$pid" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

write_nats_config() {
  include_old=$1
  users=$(jq -nc \
    --slurpfile permissions "$test_dir/permissions.json" \
    --argjson includeOld "$include_old" '
      [{user:"provisioner",password:"provision-secret",
        permissions:{publish:{allow:[">"]},subscribe:{allow:[">"]}}}] +
      (if $includeOld then
        [{user:"runtime-old",password:"runtime-old-secret",permissions:$permissions[0]}]
       else [] end) +
      [{user:"runtime-new",password:"runtime-new-secret",permissions:$permissions[0]}]')
  jq -n \
    --arg listen "127.0.0.1:$nats_port" \
    --arg store "$test_dir/jetstream" \
    --argjson users "$users" \
    '{listen:$listen,jetstream:{store_dir:$store},authorization:{users:$users}}' \
    >"$test_dir/nats.json"
}

start_node() {
  index=$1
  user=$2
  password=$3
  port=$((base_http_port + index - 1))
  CELLD_TEST_SCRIPT_PATH=$example_dir/benchmark.js \
  CELLD_TEST_QUEUE_BINDINGS=BENCH_WORK=jobs,BENCH_ACKS=jobs \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"jobs","max_batch_size":20,"max_batch_timeout":1,"max_retries":3}]' \
  CELLD_TEST_QUEUE_POLICIES='[{"queue":"jobs","max_bytes":10485760,"max_messages":10000}]' \
  CELLD_NATS_URLS="nats://$user:$password@127.0.0.1:$nats_port" \
  CELLD_NATS_NAMESPACE=provisioning-test \
  CELLD_NATS_REPLICAS=1 \
  CELLD_NATS_MODE=runtime \
  CELLD_QUEUE_DEPLOYMENT_GENERATION=deploy-1 \
  CELLD_WORKERS=1 \
  RUST_LOG=celld=warn \
  "$celld_bin" --listen "127.0.0.1:$port" >"$test_dir/celld-$index.log" 2>&1 &
  started_pid=$!
  pids="$pids $started_pid"
  wait_ready "$port" "$started_pid" || fail "runtime node $index did not become ready"
}

expect_runtime_failure() {
  label=$1
  policies=$2
  expected_code=$3
  port=$((base_http_port + 20))
  CELLD_TEST_SCRIPT_PATH=$example_dir/benchmark.js \
  CELLD_TEST_QUEUE_BINDINGS=BENCH_WORK=jobs,BENCH_ACKS=jobs \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"jobs","max_batch_size":20,"max_batch_timeout":1,"max_retries":3}]' \
  CELLD_TEST_QUEUE_POLICIES="$policies" \
  CELLD_NATS_URLS="nats://runtime-old:runtime-old-secret@127.0.0.1:$nats_port" \
  CELLD_NATS_NAMESPACE=provisioning-test \
  CELLD_NATS_REPLICAS=1 \
  CELLD_NATS_MODE=runtime \
  CELLD_QUEUE_DEPLOYMENT_GENERATION=deploy-1 \
  RUST_LOG=celld=warn \
  "$celld_bin" --listen "127.0.0.1:$port" >"$test_dir/$label.log" 2>&1 &
  failed_pid=$!
  for attempt in $(seq 1 200); do
    kill -0 "$failed_pid" 2>/dev/null || break
    sleep 0.05
  done
  if kill -0 "$failed_pid" 2>/dev/null; then
    kill "$failed_pid" 2>/dev/null || true
    wait "$failed_pid" 2>/dev/null || true
    fail "$label runtime unexpectedly stayed running"
  fi
  if wait "$failed_pid"; then fail "$label runtime unexpectedly exited successfully"; fi
  grep -q "$expected_code" "$test_dir/$label.log" ||
    fail "$label runtime did not report $expected_code"
}

if [ ! -x "$celld_bin" ]; then fail "build celld first"; fi
for command in "$nats_bin" jq curl python3; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done

jq -n '[{queue:"jobs",max_bytes:10485760,max_messages:10000}]' \
  >"$test_dir/policies.json"
jq -n '[{queue:"jobs",max_batch_size:20,max_batch_timeout:1,max_retries:3}]' \
  >"$test_dir/consumers.json"
"$celld_bin" queues plan --namespace provisioning-test \
  --policies "$test_dir/policies.json" --consumers "$test_dir/consumers.json" \
  --replicas 1 --generation deploy-1 >"$test_dir/plan.json"
"$celld_bin" queues permissions --plan "$test_dir/plan.json" \
  >"$test_dir/permissions.json"

write_nats_config true
"$nats_bin" -c "$test_dir/nats.json" >"$test_dir/nats.log" 2>&1 &
nats_pid=$!
for attempt in $(seq 1 200); do
  grep -q "Server is ready" "$test_dir/nats.log" 2>/dev/null && break
  sleep 0.05
done
grep -q "Server is ready" "$test_dir/nats.log" || fail "NATS did not start"

expect_runtime_failure missing-resource \
  '[{"queue":"jobs","max_bytes":10485760,"max_messages":10000}]' \
  QUEUE_RESOURCE_MISSING

CELLD_NATS_URLS="nats://provisioner:provision-secret@127.0.0.1:$nats_port" \
CELLD_NATS_ALLOW_INSECURE=on \
"$celld_bin" queues reconcile --development --plan "$test_dir/plan.json" \
  >"$test_dir/reconcile-1.json" || fail "initial privileged reconcile failed"
jq -e '.deployment_generation == "deploy-1" and .changes == 3' \
  "$test_dir/reconcile-1.json" >/dev/null || fail "initial reconcile audit was incorrect"

CELLD_NATS_URLS="nats://provisioner:provision-secret@127.0.0.1:$nats_port" \
CELLD_NATS_ALLOW_INSECURE=on \
"$celld_bin" queues reconcile --development --plan "$test_dir/plan.json" \
  >"$test_dir/reconcile-2.json" || fail "idempotent privileged reconcile failed"
jq -e '.changes == 0' "$test_dir/reconcile-2.json" >/dev/null ||
  fail "second reconcile was not idempotent"

reconcile_pids=
for suffix in a b; do
  CELLD_NATS_URLS="nats://provisioner:provision-secret@127.0.0.1:$nats_port" \
  CELLD_NATS_ALLOW_INSECURE=on \
  "$celld_bin" queues reconcile --development --plan "$test_dir/plan.json" \
    >"$test_dir/reconcile-concurrent-$suffix.json" &
  reconcile_pids="$reconcile_pids $!"
done
for pid in $reconcile_pids; do
  wait "$pid" || fail "concurrent queue reconcile failed"
done
for suffix in a b; do
  jq -e '.deployment_generation == "deploy-1" and .changes == 0' \
    "$test_dir/reconcile-concurrent-$suffix.json" >/dev/null ||
    fail "concurrent reconcile audit was incorrect"
done

expect_runtime_failure mismatched-resource \
  '[{"queue":"jobs","max_bytes":10485760,"max_messages":9999}]' \
  QUEUE_RESOURCE_MISMATCH

if grep -F -e provision-secret -e runtime-old-secret -e runtime-new-secret \
  "$test_dir"/plan.json "$test_dir"/reconcile-*.json >/dev/null; then
  fail "queue plan or audit output contained a credential"
fi

CELLD_NATS_URLS="nats://runtime-old:runtime-old-secret@127.0.0.1:$nats_port" \
CELLD_NATS_ALLOW_INSECURE=on \
"$celld_bin" queues diff --development --plan "$test_dir/plan.json" \
  >"$test_dir/runtime-diff.json" || fail "runtime read-only diff failed"
jq -e '.ok and (.changes | length == 0)' "$test_dir/runtime-diff.json" >/dev/null ||
  fail "runtime credentials could not inspect the declared resources"
python3 "$example_dir/runtime-permission-probe.py" --port "$nats_port" \
  --user runtime-old --password runtime-old-secret >/dev/null
if CELLD_NATS_URLS="nats://runtime-old:runtime-old-secret@127.0.0.1:$nats_port" \
  CELLD_NATS_ALLOW_INSECURE=on \
  "$celld_bin" queues pause --development --plan "$test_dir/plan.json" \
    --queue jobs --ingress-only >/dev/null 2>&1; then
  fail "runtime credentials authorized a lifecycle mutation"
fi
pause_state=$(CELLD_NATS_URLS="nats://provisioner:provision-secret@127.0.0.1:$nats_port" \
  CELLD_NATS_ALLOW_INSECURE=on \
  "$celld_bin" queues describe --development --plan "$test_dir/plan.json" \
    --queue jobs | jq -r '.pause.ingress')
[ "$pause_state" = false ] || fail "denied lifecycle mutation changed queue state"

start_node 1 runtime-old runtime-old-secret
start_node 2 runtime-old runtime-old-secret
start_node 3 runtime-old runtime-old-secret

body='{"target":"work","runId":"provisioning","count":300,"batchSize":20,"concurrency":4,"payloadBytes":32}'
curl -fsS -X POST "http://127.0.0.1:$base_http_port/benchmark/publish" \
  -H 'content-type: application/json' --data "$body" >"$test_dir/publish.json"
jq -e '.count == 300' "$test_dir/publish.json" >/dev/null || fail "publish failed"

for attempt in $(seq 1 400); do
  total=0
  for index in 1 2 3; do
    port=$((base_http_port + index - 1))
    count=$(curl -fsS "http://127.0.0.1:$port/benchmark/status?runId=provisioning" \
      2>/dev/null | jq -r '.unique // 0' 2>/dev/null || echo 0)
    total=$((total + count))
  done
  [ "$total" -eq 300 ] && break
  sleep 0.05
done
if [ "$total" -ne 300 ]; then
  for index in 1 2 3; do
    port=$((base_http_port + index - 1))
    curl -fsS "http://127.0.0.1:$port/benchmark/status?runId=provisioning" \
      >"$test_dir/status-$index.json" 2>/dev/null || true
    curl -fsS "http://127.0.0.1:$port/__celld/queues/status" \
      >"$test_dir/queue-status-$index.json" 2>/dev/null || true
  done
  fail "three runtime-only nodes processed $total of 300 messages"
fi

# Rotate one node at a time onto the overlapping credential.
old_pids=$pids
pids=
index=0
for pid in $old_pids; do
  index=$((index + 1))
  kill "$pid"
  wait "$pid" 2>/dev/null || true
  start_node "$index" runtime-new runtime-new-secret
done
write_nats_config false
kill -HUP "$nats_pid"
sleep 0.25
python3 "$example_dir/runtime-permission-probe.py" --port "$nats_port" \
  --user runtime-new --password runtime-new-secret >/dev/null

echo "Queue provisioning and runtime credential tests succeeded."
