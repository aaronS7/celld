#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
nats_bin=${NATS_SERVER_BIN:-nats-server}
test_dir=$(mktemp -d)
nats_port=${CELLD_LIFECYCLE_NATS_PORT:-14822}
nats_monitor_port=${CELLD_LIFECYCLE_NATS_MONITOR_PORT:-18822}
nats_cluster_port=${CELLD_LIFECYCLE_NATS_CLUSTER_PORT:-16822}
base_http_port=${CELLD_LIFECYCLE_PORT:-19287}
replicas=${CELLD_LIFECYCLE_REPLICAS:-1}
nats_pid_1=
nats_pid_2=
nats_pid_3=
nats_urls=
node_a=
node_b=

cleanup() {
  for pid in "$node_a" "$node_b" "$nats_pid_1" "$nats_pid_2" "$nats_pid_3"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done
  for attempt in $(seq 1 100); do
    alive=false
    for pid in "$node_a" "$node_b" "$nats_pid_1" "$nats_pid_2" "$nats_pid_3"; do
      if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then alive=true; fi
    done
    [ "$alive" = false ] && break
    sleep 0.05
  done
  for pid in "$node_a" "$node_b" "$nats_pid_1" "$nats_pid_2" "$nats_pid_3"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then kill -9 "$pid" 2>/dev/null || true; fi
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  if [ "${CELLD_KEEP_TEST_DIR:-0}" = 1 ]; then
    echo "Preserved lifecycle test directory: $test_dir" >&2
  else
    rm -rf -- "$test_dir"
  fi
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  for log in "$test_dir"/*.log; do
    [ -f "$log" ] && sed -n '1,220p' "$log" >&2 || true
  done
  exit 1
}

start_nats_node() {
  index=$1
  client_port=$((nats_port + index - 1))
  monitor_port=$((nats_monitor_port + index - 1))
  log=$test_dir/nats-$index.log
  store=$test_dir/jetstream-$index
  : >"$log"
  if [ "$replicas" -eq 1 ]; then
    "$nats_bin" -js --server_name nats-1 -a 127.0.0.1 -p "$client_port" \
      -m "$monitor_port" -sd "$store" >"$log" 2>&1 &
  else
    route_port=$((nats_cluster_port + index - 1))
    routes=
    for peer in 1 2 3; do
      if [ "$peer" -ne "$index" ]; then
        [ -n "$routes" ] && routes=$routes,
        routes=${routes}nats://127.0.0.1:$((nats_cluster_port + peer - 1))
      fi
    done
    "$nats_bin" -js --server_name "nats-$index" \
      -a 127.0.0.1 -p "$client_port" -m "$monitor_port" \
      --cluster_name CELLD_QUEUE_LIFECYCLE \
      --cluster "nats://127.0.0.1:$route_port" --routes "$routes" \
      -sd "$store" >"$log" 2>&1 &
  fi
  started_pid=$!
}

start_nats() {
  start_nats_node 1
  nats_pid_1=$started_pid
  if [ "$replicas" -eq 3 ]; then
    start_nats_node 2
    nats_pid_2=$started_pid
    start_nats_node 3
    nats_pid_3=$started_pid
  fi
  for index in $(seq 1 "$replicas"); do
    log=$test_dir/nats-$index.log
    for attempt in $(seq 1 300); do
      grep -q "Server is ready" "$log" 2>/dev/null && break
      sleep 0.05
    done
    grep -q "Server is ready" "$log" || return 1
  done
  if [ "$replicas" -eq 3 ]; then
    for index in 1 2 3; do
      monitor_port=$((nats_monitor_port + index - 1))
      for attempt in $(seq 1 400); do
        state=$(curl -fsS "http://127.0.0.1:$monitor_port/jsz" 2>/dev/null || true)
        ready=$(printf '%s' "$state" | jq -r \
          '(.meta_cluster.cluster_size == 3) and ((.meta_cluster.leader // "") != "")' \
          2>/dev/null || true)
        [ "$ready" = true ] && break
        sleep 0.05
      done
      [ "$ready" = true ] || return 1
    done
  fi
  nats_urls=
  for index in $(seq 1 "$replicas"); do
    [ -n "$nats_urls" ] && nats_urls=$nats_urls,
    nats_urls=${nats_urls}nats://127.0.0.1:$((nats_port + index - 1))
  done
}

stop_nats() {
  for pid in "$nats_pid_1" "$nats_pid_2" "$nats_pid_3"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done
  for pid in "$nats_pid_1" "$nats_pid_2" "$nats_pid_3"; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
  nats_pid_1=
  nats_pid_2=
  nats_pid_3=
}

wait_queue_replicas() {
  [ "$replicas" -eq 1 ] && return 0
  for attempt in $(seq 1 1200); do
    states=
    for index in 1 2 3; do
      monitor=$((nats_monitor_port + index - 1))
      state=$(curl -fsS \
        "http://127.0.0.1:$monitor/jsz?streams=true&consumers=true&config=true" \
        2>/dev/null || echo '{}')
      states=$states${states:+
}$state
    done
    current=$(printf '%s\n' "$states" | jq -sr '
      [to_entries[] | {server: ("nats-" + ((.key + 1) | tostring)), state: .value}] as $nodes |
      [$nodes[] as $node | $node.state.account_details[].stream_detail[]? |
        select(.name | startswith("CELLD_Q_") or startswith("CELLD_DLQ_")) |
        select(.cluster.leader == $node.server)] as $streams |
      [$nodes[] as $node | $node.state.account_details[].stream_detail[].consumer_detail[]? |
        select(.cluster.leader == $node.server)] as $consumers |
      (($streams | length) == 2) and
      all($streams[];
        (((.cluster.replicas // []) | length) == 2) and
        all(.cluster.replicas[]?; .current == true and .offline != true)) and
      (($consumers | length) == 1) and
      all($consumers[];
        (((.cluster.replicas // []) | length) == 2) and
        all(.cluster.replicas[]?; .current == true and .offline != true))' \
      2>/dev/null || true)
    [ "$current" = true ] && return 0
    sleep 0.05
  done
  return 1
}

queue_cmd() {
  CELLD_NATS_URLS="$nats_urls" \
  CELLD_NATS_ALLOW_INSECURE=on \
    "$celld_bin" queues "$@" --development
}

start_node() {
  index=$1
  generation=$2
  port=$((base_http_port + index - 1))
  CELLD_TEST_SCRIPT_PATH=$example_dir/index.js \
  CELLD_TEST_QUEUE_BINDINGS=TASKS=jobs \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"jobs","max_batch_size":10,"max_batch_timeout":1,"max_retries":1}]' \
  CELLD_TEST_QUEUE_POLICIES='[{"queue":"jobs","max_bytes":10485760,"max_messages":10000}]' \
  CELLD_NATS_URLS="$nats_urls" \
  CELLD_NATS_NAMESPACE=lifecycle-test \
  CELLD_NATS_REPLICAS=$replicas \
  CELLD_NATS_MODE=runtime \
  CELLD_QUEUE_DEPLOYMENT_GENERATION=$generation \
  CELLD_WORKERS=1 \
  RUST_LOG=celld=warn \
  "$celld_bin" --listen "127.0.0.1:$port" >"$test_dir/node-$index.log" 2>&1 &
  started_pid=$!
  for attempt in $(seq 1 400); do
    curl -fsS "http://127.0.0.1:$port/__celld/ready" >/dev/null 2>&1 && return 0
    kill -0 "$started_pid" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

processed() {
  port=$1
  curl -fsS "http://127.0.0.1:$port/processed" | jq 'length'
}

wait_total() {
  expected=$1
  for attempt in $(seq 1 600); do
    count_a=$(processed "$base_http_port" 2>/dev/null || echo 0)
    count_b=$(processed "$((base_http_port + 1))" 2>/dev/null || echo 0)
    total=$((count_a + count_b))
    [ "$total" -ge "$expected" ] && return 0
    sleep 0.05
  done
  return 1
}

wait_runtime_pause() {
  ingress=$1
  delivery=$2
  for attempt in $(seq 1 400); do
    state_a=$(curl -fsS "http://127.0.0.1:$base_http_port/__celld/queues/status" \
      2>/dev/null || echo '{}')
    state_b=$(curl -fsS "http://127.0.0.1:$((base_http_port + 1))/__celld/queues/status" \
      2>/dev/null || echo '{}')
    converged=$(printf '%s\n%s\n' "$state_a" "$state_b" | jq -s \
      --argjson ingress "$ingress" --argjson delivery "$delivery" \
      'length == 2 and all(.[];
        .pause.jobs.ingress == $ingress and .pause.jobs.delivery == $delivery and
        ($delivery == false or
          any(.components[]; .component == "consumer:jobs" and .state == "idle")))' \
      2>/dev/null || true)
    [ "$converged" = true ] && return 0
    sleep 0.05
  done
  return 1
}

wait_runtime_generation() {
  generation=$1
  for attempt in $(seq 1 400); do
    state_a=$(curl -fsS "http://127.0.0.1:$base_http_port/__celld/queues/status" \
      2>/dev/null || echo '{}')
    state_b=$(curl -fsS "http://127.0.0.1:$((base_http_port + 1))/__celld/queues/status" \
      2>/dev/null || echo '{}')
    converged=$(printf '%s\n%s\n' "$state_a" "$state_b" | jq -sr \
      --arg generation "$generation" \
      'length == 2 and all(.[]; .active_consumer_generations.jobs == $generation)' \
      2>/dev/null || true)
    [ "$converged" = true ] && return 0
    sleep 0.05
  done
  return 1
}

wait_archive_ready() {
  expected_messages=$1
  for attempt in $(seq 1 400); do
    description=$(queue_cmd describe --plan "$test_dir/plan.json" --queue jobs \
      2>/dev/null || echo '{}')
    ready=$(printf '%s' "$description" | jq -r --argjson expected "$expected_messages" '
      .pause.ingress == true and .pause.delivery == true and
      .primary.messages == $expected and .consumer.ack_pending == 0' \
      2>/dev/null || true)
    [ "$ready" = true ] && return 0
    sleep 0.05
  done
  return 1
}

enqueue_batch() {
  port=$1
  body=$2
  curl -fsS -X POST "http://127.0.0.1:$port/enqueue-batch" \
    -H 'content-type: application/json' --data "$body"
}

if [ ! -x "$celld_bin" ]; then fail "build celld first"; fi
for command in "$nats_bin" jq curl; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done
case "$replicas" in
  1|3) ;;
  *) fail "CELLD_LIFECYCLE_REPLICAS must be 1 or 3" ;;
esac

jq -n '[{queue:"jobs",max_bytes:10485760,max_messages:10000}]' \
  >"$test_dir/policies.json"
jq -n '[{queue:"jobs",max_batch_size:10,max_batch_timeout:1,max_retries:1}]' \
  >"$test_dir/consumers.json"
"$celld_bin" queues plan --namespace lifecycle-test \
  --policies "$test_dir/policies.json" --consumers "$test_dir/consumers.json" \
  --replicas "$replicas" --generation gen-a >"$test_dir/plan.json"
start_nats || fail "NATS did not start"
queue_cmd reconcile --plan "$test_dir/plan.json" >"$test_dir/reconcile.json"
wait_queue_replicas || fail "R3 queue replicas did not become current"
start_node 1 gen-a || fail "generation A node did not start"
node_a=$started_pid
start_node 2 gen-b || fail "generation B node did not start"
node_b=$started_pid

batch=$(jq -nc '[range(0;40) | {sequence:.}]')
enqueue_batch "$base_http_port" "$batch" >/dev/null
wait_total 40 || fail "initial generation did not consume the queue"
[ "$(processed $((base_http_port + 1)))" -eq 0 ] ||
  fail "inactive generation consumed before handoff"

queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --ingress-only >/dev/null
wait_runtime_pause true false || fail "ingress pause did not converge across runtime nodes"
status=$(curl -sS -o "$test_dir/paused-response" -w '%{http_code}' -X POST \
  "http://127.0.0.1:$base_http_port/enqueue" \
  -H 'content-type: application/json' --data '{"paused":true}' || true)
[ "$status" != 202 ] || fail "ingress pause accepted new work"

queue_cmd resume --plan "$test_dir/plan.json" --queue jobs --ingress-only >/dev/null
queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --delivery-only >/dev/null
wait_runtime_pause false true || fail "delivery pause did not converge across runtime nodes"
before=$(processed "$base_http_port")
enqueue_batch "$base_http_port" '[{"held":1},{"held":2},{"held":3}]' >/dev/null
sleep 1.25
[ "$(processed "$base_http_port")" -eq "$before" ] ||
  fail "delivery pause dispatched new work"
description=$(queue_cmd describe --plan "$test_dir/plan.json" --queue jobs)
[ "$(printf '%s' "$description" | jq -r '.primary.messages')" -ge 3 ] ||
  fail "delivery pause did not retain the backlog"

# Pause metadata survives a complete NATS restart.
stop_nats
start_nats || fail "NATS did not restart"
wait_queue_replicas || fail "R3 queue replicas did not recover after restart"
for attempt in $(seq 1 400); do
  description=$(queue_cmd describe --plan "$test_dir/plan.json" --queue jobs 2>/dev/null || true)
  paused=$(printf '%s' "$description" | jq -r '.pause.delivery // false' 2>/dev/null || true)
  [ "$paused" = true ] && break
  sleep 0.05
done
[ "$paused" = true ] || fail "pause state did not survive NATS restart"
wait_runtime_pause false true || fail "runtime pause state did not recover after NATS restart"

queue_cmd resume --plan "$test_dir/plan.json" --queue jobs --delivery-only >/dev/null
wait_runtime_pause false false || fail "delivery resume did not converge across runtime nodes"
wait_total 43 || fail "resumed delivery did not clear held work"

count_a=$(processed "$base_http_port")
queue_cmd handoff --plan "$test_dir/plan.json" --queue jobs \
  --from-generation gen-a --to-generation gen-b --timeout-seconds 30 >/dev/null
wait_runtime_generation gen-b || fail "consumer handoff did not converge across runtime nodes"
batch=$(jq -nc '[range(0;20) | {afterHandoff:.}]')
enqueue_batch "$((base_http_port + 1))" "$batch" >/dev/null
wait_total 63 || fail "new generation did not consume after handoff"
[ "$(processed "$base_http_port")" -eq "$count_a" ] ||
  fail "old generation consumed after handoff"

queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --delivery-only >/dev/null
wait_runtime_pause false true || fail "archive delivery pause did not converge"
enqueue_batch "$((base_http_port + 1))" \
  '[{"archiveMessage":1},{"archiveMessage":2}]' >/dev/null
queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --ingress-only >/dev/null
wait_runtime_pause true true || fail "archive ingress pause did not converge"
wait_archive_ready 2 || fail "archive fixture did not reach a settled paused state"
archive_dry=$(queue_cmd archive --plan "$test_dir/plan.json" --queue jobs \
  --output "$test_dir/jobs-archive")
[ "$(printf '%s' "$archive_dry" | jq -r '.executed')" = false ] ||
  fail "archive was not dry-run by default"
queue_cmd archive --plan "$test_dir/plan.json" --queue jobs \
  --output "$test_dir/jobs-archive" --execute >"$test_dir/archive.json"
jq -e '.executed and .primary_bytes > 0 and .dlq_bytes > 0' \
  "$test_dir/archive.json" >/dev/null || fail "JetStream archive did not contain both streams"
archived_messages=$(jq -r '.primary.state.messages' "$test_dir/jobs-archive/manifest.json")
[ "$archived_messages" -eq 2 ] || fail "archive did not capture the paused primary backlog"

if queue_cmd restore --plan "$test_dir/plan.json" --queue jobs \
  --archive "$test_dir/jobs-archive" --execute >/dev/null 2>&1; then
  fail "restore overwrote existing queue streams"
fi
cp -R "$test_dir/jobs-archive" "$test_dir/jobs-archive-corrupt"
printf x >>"$test_dir/jobs-archive-corrupt/primary.snapshot"
if queue_cmd restore --plan "$test_dir/plan.json" --queue jobs \
  --archive "$test_dir/jobs-archive-corrupt" >/dev/null 2>&1; then
  fail "restore accepted a corrupted snapshot"
fi
cp -R "$test_dir/jobs-archive" "$test_dir/jobs-archive-mismatch"
jq '.deployment_generation = "wrong-generation"' \
  "$test_dir/jobs-archive-mismatch/manifest.json" \
  >"$test_dir/jobs-archive-mismatch/manifest.next"
mv "$test_dir/jobs-archive-mismatch/manifest.next" \
  "$test_dir/jobs-archive-mismatch/manifest.json"
if queue_cmd restore --plan "$test_dir/plan.json" --queue jobs \
  --archive "$test_dir/jobs-archive-mismatch" >/dev/null 2>&1; then
  fail "restore accepted a mismatched archive manifest"
fi

queue_cmd resume --plan "$test_dir/plan.json" --queue jobs >/dev/null
wait_runtime_pause false false || fail "archive fixture resume did not converge"
wait_total 65 || fail "archive fixture messages were not processed after resume"

curl -fsS -X POST "http://127.0.0.1:$((base_http_port + 1))/enqueue" \
  -H 'content-type: application/json' --data '{"failUntilAttempt":100}' >/dev/null
for attempt in $(seq 1 600); do
  entries=$(queue_cmd dlq-list --plan "$test_dir/plan.json" --queue jobs 2>/dev/null || true)
  source=$(printf '%s' "$entries" | jq -r '.[0].envelope.source_message_id // ""' \
    2>/dev/null || true)
  [ -n "$source" ] && break
  sleep 0.05
done
[ -n "$source" ] || fail "poison message did not reach the DLQ"

dry=$(queue_cmd dlq-replay --plan "$test_dir/plan.json" --queue jobs \
  --source-message-id "$source")
[ "$(printf '%s' "$dry" | jq -r '.executed')" = false ] || fail "replay was not dry-run by default"
queue_cmd dlq-replay --plan "$test_dir/plan.json" --queue jobs \
  --source-message-id "$source" --execute >/dev/null
for attempt in $(seq 1 600); do
  entries=$(queue_cmd dlq-list --plan "$test_dir/plan.json" --queue jobs 2>/dev/null || true)
  old=$(printf '%s' "$entries" | jq --arg source "$source" \
    '[.[] | select(.envelope.source_message_id == $source)] | length' 2>/dev/null || echo 1)
  [ "$old" -eq 0 ] && break
  sleep 0.05
done
[ "$old" -eq 0 ] || fail "executed replay retained its original DLQ copy"

queue_cmd drain --plan "$test_dir/plan.json" --queue jobs --timeout-seconds 30 \
  >"$test_dir/drain.json"
jq -e '.drained and .messages == 0 and .pending == 0 and .ack_pending == 0' \
  "$test_dir/drain.json" >/dev/null || fail "drain reported incorrect counters"
queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --delivery-only >/dev/null
wait_runtime_pause true true || fail "pre-delete delivery pause did not converge"

queue_cmd list --plan "$test_dir/plan.json" --json >"$test_dir/list.json"
jq -e 'length == 1 and .[0].logical_queue == "jobs"' "$test_dir/list.json" >/dev/null ||
  fail "logical inventory did not resolve exact resources"
dry=$(queue_cmd delete --plan "$test_dir/plan.json" --queue jobs --dlq delete \
  --backup "$test_dir/dlq-backup.json")
token=$(printf '%s' "$dry" | jq -r '.confirmation_token')
if queue_cmd delete --plan "$test_dir/plan.json" --queue jobs --dlq delete \
  --backup "$test_dir/dlq-backup.json" --generation gen-a --confirm stale --execute \
  >/dev/null 2>&1; then
  fail "delete accepted a stale confirmation token"
fi
queue_cmd delete --plan "$test_dir/plan.json" --queue jobs --dlq delete \
  --backup "$test_dir/dlq-backup.json" --generation gen-a --confirm "$token" --execute \
  >"$test_dir/delete.json"
jq -e '.deleted and (.remaining_resources | length == 0)' "$test_dir/delete.json" >/dev/null ||
  fail "exact-resource deletion did not complete"
[ -s "$test_dir/dlq-backup.json" ] || fail "DLQ backup was not written"

restore_dry=$(queue_cmd restore --plan "$test_dir/plan.json" --queue jobs \
  --archive "$test_dir/jobs-archive")
[ "$(printf '%s' "$restore_dry" | jq -r '.executed')" = false ] ||
  fail "restore was not dry-run by default"
queue_cmd restore --plan "$test_dir/plan.json" --queue jobs \
  --archive "$test_dir/jobs-archive" --execute >"$test_dir/restore.json"
jq -e '.executed and (.restored | length == 2)' "$test_dir/restore.json" >/dev/null ||
  fail "JetStream restore did not restore both streams"
wait_queue_replicas || fail "restored R3 queue replicas did not become current"
description=$(queue_cmd describe --plan "$test_dir/plan.json" --queue jobs)
[ "$(printf '%s' "$description" | jq -r '.primary.messages')" -eq "$archived_messages" ] ||
  fail "restored primary did not contain the archived backlog"
wait_runtime_pause true true || fail "restored pause state did not converge"
queue_cmd resume --plan "$test_dir/plan.json" --queue jobs >/dev/null
wait_runtime_pause false false || fail "restored queue resume did not converge"
wait_total $((65 + archived_messages)) || fail "restored primary backlog was not consumable"

echo "Queue lifecycle tests succeeded."
