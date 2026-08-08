#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
test_dir=$(mktemp -d)
http_port=${CELLD_EMBEDDED_TEST_PORT:-19188}
celld_pid=
embedded_shards=1
queue_policies='[{"queue":"tasks","max_bytes":10485760,"max_messages":1000,"max_age_seconds":86400},{"queue":"backlog","max_bytes":1048576,"max_messages":2,"max_age_seconds":86400},{"queue":"tiny","max_bytes":1048576,"max_messages":4,"max_age_seconds":86400}]'
restore_generation=0

cleanup() {
  if [ -n "$celld_pid" ]; then kill "$celld_pid" 2>/dev/null || true; fi
  if [ -n "$celld_pid" ]; then wait "$celld_pid" 2>/dev/null || true; fi
  if [ "${CELLD_KEEP_TEST_DIR:-0}" = 1 ]; then
    echo "Preserved embedded queue test directory: $test_dir" >&2
  else
    rm -rf -- "$test_dir"
  fi
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  [ ! -f "$test_dir/response.json" ] || cat "$test_dir/response.json" >&2
  sed -n '1,320p' "$test_dir/celld.log" >&2 2>/dev/null || true
  exit 1
}

start_celld() {
  CELLD_TEST_SCRIPT_PATH=$example_dir/index.js \
  CELLD_TEST_DO_CLASSES=EmbeddedQueueResults \
  CELLD_TEST_DO_BINDINGS=RESULTS=EmbeddedQueueResults \
  CELLD_TEST_QUEUE_BINDINGS=TASKS=tasks,BACKLOG=backlog,TINY=tiny \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"tasks","max_batch_size":10,"max_batch_timeout":1,"max_retries":2},{"queue":"tiny","max_batch_size":1,"max_batch_timeout":1,"max_retries":2}]' \
  CELLD_TEST_QUEUE_POLICIES=$queue_policies \
  CELLD_QUEUE_BACKEND=embedded \
  CELLD_QUEUE_NAMESPACE=embedded-test \
  CELLD_EMBEDDED_SHARDS=$embedded_shards \
  CELLD_EMBEDDED_LEASE_S=${CELLD_EMBEDDED_LEASE_S:-3} \
  CELLD_EMBEDDED_WORKERS=1 \
  CELLD_TEST_EMBEDDED_CONTROL_BINDING=EMBEDDED_CONTROL \
  CELLD_TEST_DATA_DIR=$test_dir/celld-data \
  CELLD_TEST_BUCKET=${CELLD_EMBEDDED_TEST_BUCKET:-} \
  CELLD_NODE=embedded-test-node \
  CELLD_OUTPUT_GATE=${CELLD_EMBEDDED_OUTPUT_GATE:-0} \
  CELLD_WORKERS=2 \
  CELLD_NATS_SHUTDOWN_GRACE_S=2 \
  RUST_LOG=${CELLD_EMBEDDED_RUST_LOG:-celld=warn} \
  "$celld_bin" --listen "127.0.0.1:$http_port" >>"$test_dir/celld.log" 2>&1 &
  celld_pid=$!
  for attempt in $(seq 1 400); do
    curl -fsS "http://127.0.0.1:$http_port/__celld/ready" >/dev/null 2>&1 && return 0
    kill -0 "$celld_pid" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

discard_local_state() {
  [ "${CELLD_EMBEDDED_FORCE_BUCKET_RESTORE:-0}" = 1 ] || return 0
  restore_generation=$((restore_generation + 1))
  mv "$test_dir/celld-data" "$test_dir/celld-data-before-restore-$restore_generation"
}

post() {
  path=$1
  body=$2
  curl -fsS -X POST "http://127.0.0.1:$http_port$path" \
    -H 'content-type: application/json' --data "$body"
}

send() {
  post /send "$1"
}

state() {
  curl -fsS "http://127.0.0.1:$http_port/results"
}

queue_status() {
  curl -fsS "http://127.0.0.1:$http_port/control/status?queue=$1"
}

bucket_fault() {
  [ -n "${CELLD_EMBEDDED_S3_FAULT_CONTROL:-}" ] || return 0
  curl -fsS -X POST "$CELLD_EMBEDDED_S3_FAULT_CONTROL/fault" \
    -H 'content-type: application/json' --data "$1" >/dev/null
}

embedded_ltx_count() {
  [ -n "${CELLD_EMBEDDED_LTX_ROOT:-}" ] || { echo 0; return; }
  "${CELLD_EMBEDDED_MC_BIN:-mc}" find "$CELLD_EMBEDDED_LTX_ROOT/cells" \
    --name '*.ltx' | wc -l
}

expect_send_error() {
  path=$1
  body=$2
  expected=$3
  status=$(curl -sS -o "$test_dir/response.json" -w '%{http_code}' -X POST \
    "http://127.0.0.1:$http_port$path" -H 'content-type: application/json' --data "$body")
  [ "$status" -ge 400 ] || fail "send unexpectedly succeeded while expecting $expected"
  jq -e --arg expected "$expected" '.code == $expected' "$test_dir/response.json" >/dev/null ||
    fail "send did not return $expected"
}

wait_effect() {
  key=$1
  for attempt in $(seq 1 600); do
    snapshot=$(state 2>/dev/null || true)
    printf '%s' "$snapshot" | jq -e --arg key "$key" '.effects[$key] != null' \
      >/dev/null 2>&1 && return 0
    sleep 0.05
  done
  return 1
}

observed_count() {
  key=$1
  state | jq -r --arg key "$key" '[.observed[] | select(.effectKey == $key)] | length'
}

wait_observed() {
  key=$1
  expected=$2
  for attempt in $(seq 1 400); do
    count=$(observed_count "$key" 2>/dev/null || echo 0)
    [ "$count" -ge "$expected" ] && return 0
    sleep 0.05
  done
  return 1
}

wait_dlq() {
  queue=$1
  expected=$2
  for attempt in $(seq 1 600); do
    snapshot=$(queue_status "$queue" 2>/dev/null || true)
    count=$(printf '%s' "$snapshot" | jq -r \
      '[.shards[]? | .dlqMessages // 0] | add // 0' 2>/dev/null || echo -1)
    [ "$count" -eq "$expected" ] && return 0
    sleep 0.05
  done
  return 1
}

wait_messages() {
  queue=$1
  expected=$2
  for attempt in $(seq 1 400); do
    snapshot=$(queue_status "$queue" 2>/dev/null || true)
    count=$(printf '%s' "$snapshot" | jq -r \
      '[.shards[]? | .messages // 0] | add // 0' 2>/dev/null || echo -1)
    [ "$count" -eq "$expected" ] && return 0
    sleep 0.05
  done
  return 1
}

wait_last_error() {
  queue=$1
  expected=$2
  for attempt in $(seq 1 600); do
    snapshot=$(queue_status "$queue" 2>/dev/null || true)
    actual=$(printf '%s' "$snapshot" | jq -r \
      '[.shards[]? | .lastError // empty][0] // ""' 2>/dev/null || true)
    [ "$actual" = "$expected" ] && return 0
    sleep 0.05
  done
  return 1
}

kill_and_wait() {
  signal=$1
  kill "-$signal" "$celld_pid"
  if [ "$signal" = KILL ]; then
    wait "$celld_pid" 2>/dev/null || true
  else
    for attempt in $(seq 1 200); do
      kill -0 "$celld_pid" 2>/dev/null || break
      sleep 0.05
    done
    kill -0 "$celld_pid" 2>/dev/null && fail "celld did not stop after SIG$signal"
    wait "$celld_pid" || fail "celld did not exit cleanly after SIG$signal"
  fi
  celld_pid=
}

if [ ! -x "$celld_bin" ]; then fail "build celld first"; fi
for command in curl jq; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done

start_celld || fail "embedded queue celld did not start"
curl -fsS "http://127.0.0.1:$http_port/__celld/queues/status" |
  jq -e '.backend == "embedded" and .ready == true and .nats_connected == null and
    .embedded.ok == true and (.embedded.snapshot.queues | length) == 3' >/dev/null ||
  fail "embedded queue status was not ready"

if [ "${CELLD_EMBEDDED_ENQUEUE_RECOVERY_ONLY:-0}" = 1 ]; then
  post '/control/pause?queue=tasks' '{"ingress":false,"delivery":true}' >/dev/null
  send '{"key":"enqueue-recovery","body":{"effectKey":"enqueue-recovery"}}' >/dev/null
  kill_and_wait KILL
  discard_local_state
  start_celld || fail "celld did not restart after an acknowledged enqueue"
  post '/control/resume?queue=tasks' '{"ingress":false,"delivery":true}' >/dev/null
  wait_effect enqueue-recovery || fail "acknowledged enqueue did not survive local-state loss"
  echo "Embedded acknowledged-enqueue recovery test succeeded."
  exit 0
fi

if [ "${CELLD_EMBEDDED_REENTRANT_RECOVERY_ONLY:-0}" = 1 ]; then
  send '{"key":"reentrant-hold","body":{"effectKey":"reentrant-hold","delayMs":10000,"delayUntilAttempt":1}}' >/dev/null
  wait_observed reentrant-hold 1 || fail "embedded shard alarm did not enter its handler"
  post '/control/pause?queue=tasks' '{"ingress":false,"delivery":true}' >/dev/null
  send '{"key":"reentrant-recovery","body":{"effectKey":"reentrant-recovery"}}' >/dev/null
  kill_and_wait KILL
  discard_local_state
  start_celld || fail "celld did not restart after a reentrant acknowledged enqueue"
  post '/control/resume?queue=tasks' '{"ingress":false,"delivery":true}' >/dev/null
  wait_effect reentrant-recovery || fail "reentrant acknowledged enqueue did not survive local-state loss"
  echo "Embedded reentrant acknowledged-enqueue recovery test succeeded."
  exit 0
fi

if [ "${CELLD_EMBEDDED_TIMER_DRAIN_ONLY:-0}" = 1 ]; then
  messages=$(jq -nc '[range(20) | {
    key:("timer-drain-" + tostring),
    body:{effectKey:("timer-drain-" + tostring)}
  }]')
  started=$(date +%s%N)
  post /send-batch "$messages" >/dev/null
  wait_messages tasks 0 || fail "embedded timer regression queue did not drain"
  elapsed_ms=$((($(date +%s%N) - started) / 1000000))
  [ "$elapsed_ms" -lt 3000 ] ||
    fail "successful delivery retained a lease timer for ${elapsed_ms}ms"
  echo "Embedded lease-timer cancellation test succeeded in ${elapsed_ms}ms."
  exit 0
fi

if [ -n "${CELLD_EMBEDDED_S3_FAULT_CONTROL:-}" ]; then
  bucket_fault '{"delayMs":75}'
  send '{"key":"slow-bucket","body":{"effectKey":"slow-bucket"}}' >/dev/null
  wait_effect slow-bucket || fail "embedded queue did not process through a slow bucket"
  bucket_fault '{"delayMs":0,"severed":true,"closeExisting":true}'
  curl -sS --max-time 45 -o "$test_dir/outage-response.json" -w '%{http_code}' \
    -X POST "http://127.0.0.1:$http_port/send" -H 'content-type: application/json' \
    --data '{"key":"bucket-outage","body":{"effectKey":"bucket-outage"}}' \
    >"$test_dir/outage-status" &
  outage_pid=$!
  sleep 0.5
  bucket_fault '{"severed":false}'
  wait "$outage_pid" || fail "enqueue did not recover after the bucket outage"
  [ "$(cat "$test_dir/outage-status")" = 202 ] ||
    fail "bucket-outage enqueue did not return 202 after recovery"
  wait_effect bucket-outage || fail "bucket-outage enqueue was not delivered"
fi

post '/control/pause?queue=backlog' '{"ingress":true,"delivery":true}' >/dev/null
expect_send_error /send-backlog \
  '{"key":"paused-before-enqueue","body":{"effectKey":"paused-before-enqueue"}}' QUEUE_PAUSED
post '/control/resume?queue=backlog' '{"ingress":true,"delivery":true}' >/dev/null
post /send-backlog '{"key":"backlog-1","body":{"effectKey":"backlog-1"}}' >/dev/null
expect_send_error /send-backlog \
  '{"key":"backlog-2","body":{"effectKey":"backlog-2"}}' QUEUE_FULL

send '{"key":"basic","body":{"effectKey":"basic","kind":"basic"}}' >/dev/null
wait_effect basic || fail "basic embedded message was not delivered"
[ "$(observed_count basic)" -eq 1 ] || fail "basic message was delivered more than once"
send '{"key":"basic","body":{"effectKey":"basic","kind":"duplicate"}}' >/dev/null
sleep 0.3
[ "$(observed_count basic)" -eq 1 ] || fail "stable message ID did not deduplicate a retry"

post /send-batch '[{"key":"same-batch","body":{"effectKey":"same-batch"}},{"key":"same-batch","body":{"effectKey":"same-batch"}}]' >/dev/null
wait_effect same-batch || fail "same-batch message was not delivered"
[ "$(observed_count same-batch)" -eq 1 ] || fail "duplicate IDs in one batch were not suppressed"
post /send-batch '[{"key":"batch-a","body":{"effectKey":"batch-a"}},{"key":"batch-b","body":{"effectKey":"batch-b"}}]' >/dev/null
wait_effect batch-a || fail "first batch message was not delivered"
wait_effect batch-b || fail "second batch message was not delivered"

send '{"key":"retry","body":{"effectKey":"retry","failUntilAttempt":1}}' >/dev/null
wait_effect retry || fail "retryable handler failure did not recover"
state | jq -e '[.observed[] | select(.effectKey == "retry") | .attempts] == [1,2]' \
  >/dev/null || fail "retry attempts were not 1 then 2"

send '{"key":"long-handler","body":{"effectKey":"long-handler","delayMs":4200,"delayUntilAttempt":1}}' >/dev/null
wait_effect long-handler || fail "long handler did not finish"
[ "$(observed_count long-handler)" -eq 1 ] || fail "lease renewal allowed duplicate long-handler delivery"

send '{"key":"poison","body":{"effectKey":"poison","poison":true}}' >/dev/null
wait_dlq tasks 1 || fail "poison message did not reach the durable DLQ"
[ "$(observed_count poison)" -eq 3 ] || fail "poison message did not exhaust three attempts"
post /allow/poison '{}' >/dev/null
post '/control/redrive?queue=tasks' '{"limit":1}' |
  jq -e '[.results[].redriven] | add == 1' >/dev/null || fail "DLQ redrive did not move one message"
wait_effect poison || fail "redriven poison message was not processed"
wait_dlq tasks 0 || fail "redriven message remained in the DLQ"

post /send-tiny '{"key":"tiny-poison-1","body":{"effectKey":"tiny-poison-1","poison":true}}' >/dev/null
wait_dlq tiny 1 || fail "first tiny poison message did not reach DLQ"
post /send-tiny '{"key":"tiny-poison-2","body":{"effectKey":"tiny-poison-2","poison":true}}' >/dev/null
wait_dlq tiny 2 || fail "second tiny poison message did not fill DLQ"
post /send-tiny '{"key":"tiny-poison-3","body":{"effectKey":"tiny-poison-3","poison":true}}' >/dev/null
wait_last_error tiny DLQ_FULL || fail "full DLQ was not reported"
expect_send_error /send-tiny \
  '{"key":"tiny-blocked","body":{"effectKey":"tiny-blocked"}}' QUEUE_FULL
for key in tiny-poison-1 tiny-poison-2 tiny-poison-3; do
  post "/allow/$key" '{}' >/dev/null
done
post '/control/redrive?queue=tiny' '{"limit":1}' |
  jq -e '[.results[].redriven] | add == 1' >/dev/null ||
  fail "full DLQ recovery did not redrive one message"
wait_effect tiny-poison-1 || fail "first tiny DLQ message did not recover"
wait_effect tiny-poison-3 || fail "DLQ-full source was not retried after space was freed"
wait_dlq tiny 1 || fail "tiny DLQ did not retain exactly one source"
post '/control/redrive?queue=tiny' '{"limit":1}' >/dev/null
wait_effect tiny-poison-2 || fail "second tiny DLQ message did not redrive"
wait_dlq tiny 0 || fail "tiny DLQ did not clear after recovery"
post /send-tiny '{"key":"tiny-after-recovery","body":{"effectKey":"tiny-after-recovery"}}' >/dev/null
wait_effect tiny-after-recovery || fail "queue ingress did not recover after DLQ pressure"

post '/control/pause?queue=tasks' '{"ingress":false,"delivery":true}' >/dev/null
send '{"key":"paused-delivery","body":{"effectKey":"paused-delivery"}}' >/dev/null
sleep 0.5
[ "$(observed_count paused-delivery)" -eq 0 ] || fail "delivery pause did not hold work"
wait_messages tasks 1 || fail "paused work was not retained"
post '/control/resume?queue=tasks' '{"ingress":false,"delivery":true}' >/dev/null
wait_effect paused-delivery || fail "resumed work was not delivered"

post '/control/pause?queue=tasks' '{"ingress":false,"delivery":true}' >/dev/null
send '{"key":"enqueue-recovery","body":{"effectKey":"enqueue-recovery"}}' >/dev/null
kill_and_wait KILL
discard_local_state
start_celld || fail "celld did not restart after an acknowledged enqueue"
post '/control/resume?queue=tasks' '{"ingress":false,"delivery":true}' >/dev/null
wait_effect enqueue-recovery || fail "acknowledged enqueue did not survive local-state loss"

send '{"key":"claim-crash","body":{"effectKey":"claim-crash","delayMs":10000,"delayUntilAttempt":1}}' >/dev/null
wait_observed claim-crash 1 || fail "crash-recovery message was not claimed"
kill_and_wait KILL
discard_local_state
start_celld || fail "celld did not restart after a claimed-message crash"
queue_status tasks >/dev/null
wait_effect claim-crash || fail "claimed message was not recovered after lease expiry"
state | jq -e '[.observed[] | select(.effectKey == "claim-crash") | .attempts] == [1,2]' \
  >/dev/null || fail "crash recovery did not fence the first lease"

send '{"key":"completion-crash","body":{"effectKey":"completion-crash","delayAfterEffectMs":10000,"delayAfterEffectUntilAttempt":1}}' >/dev/null
wait_effect completion-crash || fail "completion-boundary effect was not committed"
kill_and_wait KILL
discard_local_state
start_celld || fail "celld did not restart after a completion-boundary crash"
queue_status tasks >/dev/null
wait_observed completion-crash 2 || fail "completion-boundary message was not redelivered"
wait_messages tasks 0 || fail "completion-boundary redelivery did not settle"
state | jq -e '.effects["completion-crash"].attempts == 1 and
  ([.observed[] | select(.effectKey == "completion-crash") | .attempts] == [1,2])' \
  >/dev/null || fail "completion-boundary redelivery repeated the durable effect"

send '{"key":"durable-dlq","body":{"effectKey":"durable-dlq","poison":true}}' >/dev/null
wait_dlq tasks 1 || fail "second poison message did not reach DLQ"
kill_and_wait TERM
discard_local_state
start_celld || fail "celld did not restart with a durable DLQ"
wait_dlq tasks 1 || fail "DLQ state did not survive restart"
post /allow/durable-dlq '{}' >/dev/null
post '/control/redrive?queue=tasks' '{"limit":1}' >/dev/null
wait_effect durable-dlq || fail "durable DLQ message did not redrive after restart"

send '{"key":"graceful-claim","body":{"effectKey":"graceful-claim","delayMs":10000,"delayUntilAttempt":1}}' >/dev/null
wait_observed graceful-claim 1 || fail "graceful-shutdown message was not claimed"
kill_and_wait TERM
discard_local_state
start_celld || fail "celld did not restart after graceful shutdown"
queue_status tasks >/dev/null
wait_effect graceful-claim || fail "graceful shutdown did not leave claimed work recoverable"
state | jq -e '[.observed[] | select(.effectKey == "graceful-claim") | .attempts] == [1,2]' \
  >/dev/null || fail "graceful shutdown recovery did not use a new lease"
wait_messages tasks 0 || fail "embedded queue did not become idle"

if [ -n "${CELLD_EMBEDDED_LTX_ROOT:-}" ]; then
  sleep 0.5
  idle_ltx=$(embedded_ltx_count)
  sleep 6
  [ "$(embedded_ltx_count)" -eq "$idle_ltx" ] ||
    fail "idle embedded queues produced periodic LTX writes"
fi

curl -fsS "http://127.0.0.1:$http_port/__celld/metrics" |
  tee "$test_dir/metrics.txt" >/dev/null
grep -q 'celld_queue_dependency_connected{backend="embedded"} 1' "$test_dir/metrics.txt" ||
  fail "embedded dependency metric is missing"
grep -q 'celld_queue_embedded_snapshot_up 1' "$test_dir/metrics.txt" ||
  fail "embedded shard snapshot metric is missing"
grep -q 'celld_queue_embedded_shards_configured{queue="tasks"} 1' \
  "$test_dir/metrics.txt" || fail "embedded configured-shard metric is missing"
if grep -q '^celld_queue_nats_' "$test_dir/metrics.txt"; then
  fail "embedded metrics exposed NATS compatibility fields"
fi
kill_and_wait TERM

embedded_shards=2
queue_policies='[{"queue":"tasks","max_bytes":10485760,"max_messages":1000,"max_age_seconds":86400},{"queue":"backlog","max_bytes":1048576,"max_messages":4,"max_age_seconds":86400},{"queue":"tiny","max_bytes":1048576,"max_messages":4,"max_age_seconds":86400}]'
if start_celld; then fail "embedded shard count changed without an explicit migration"; fi
wait "$celld_pid" 2>/dev/null || true
celld_pid=
grep -q 'requires an explicit shard migration' "$test_dir/celld.log" ||
  fail "shard-count mismatch did not report the migration requirement"
echo "Embedded queue conformance and recovery tests succeeded."
