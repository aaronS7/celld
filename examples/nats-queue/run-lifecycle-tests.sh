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
scenario=${CELLD_LIFECYCLE_SCENARIO:-all}
archive_target=${CELLD_LIFECYCLE_ARCHIVE_TARGET:-$test_dir/jobs-archive}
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

evidence() {
  printf 'PASS %s\n' "$1"
}

plan_revision() {
  jq -er '.resources[] | select(.logical_queue == "jobs") | .consumer.consumer_revision' "$1"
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

queue_cmd_fail_after_hibernation_phase() {
  fail_phase=$1
  shift
  CELLD_NATS_URLS="$nats_urls" \
  CELLD_NATS_ALLOW_INSECURE=on \
  CELLD_QUEUE_TEST_FAIL_AFTER_HIBERNATION_PHASE="$fail_phase" \
    "$celld_bin" queues "$@" --development
}

queue_cmd_fail_at_admin_stage() {
  fail_stage=$1
  shift
  CELLD_NATS_URLS="$nats_urls" \
  CELLD_NATS_ALLOW_INSECURE=on \
  CELLD_QUEUE_ADMIN_TEST_FAILPOINT="$fail_stage:return" \
    "$celld_bin" queues "$@" --development
}

inspect_persisted_hibernation_phase() {
  expected_phase=$1
  output=$2
  queue_cmd lifecycle-describe --plan "$test_dir/plan.json" --queue jobs >"$output"
  jq -e --arg phase "$expected_phase" '
    .operation.record_status == "valid" and
    .operation.record.phase == $phase and
    (.operation.record.operation_id | type == "string" and length > 0)' \
    "$output" >/dev/null || fail "durable operation did not expose phase $expected_phase"
  inspected_operation_id=$(jq -r '.operation.record.operation_id' "$output")
}

crash_resume_archive_phase() {
  archive_phase=$1
  persisted_phase=$archive_phase
  archive_target="$test_dir/archive-crash-$archive_phase"
  crash_log="$test_dir/archive-crash-$archive_phase.log"
  if [ "$archive_phase" = lifecycle_effect_committed ]; then
    persisted_phase=archive_verified
    if queue_cmd_fail_at_admin_stage archive_after_lifecycle_commit archive \
      --plan "$test_dir/plan.json" --queue jobs --output "$archive_target" \
      --operation-timeout-seconds 1 --execute >"$crash_log" 2>&1; then
      fail "archive unexpectedly passed crash seam $archive_phase"
    fi
    grep -F 'queue admin test failpoint returned at archive_after_lifecycle_commit' \
      "$crash_log" >/dev/null || fail "archive did not stop at phase $archive_phase"
  else
    if queue_cmd_fail_after_hibernation_phase "$archive_phase" archive \
      --plan "$test_dir/plan.json" --queue jobs --output "$archive_target" \
      --operation-timeout-seconds 1 --execute >"$crash_log" 2>&1; then
      fail "archive unexpectedly passed crash seam $archive_phase"
    fi
    grep -F "injected queue hibernation crash after phase $archive_phase" \
      "$crash_log" >/dev/null || fail "archive did not stop at phase $archive_phase"
  fi
  inspect_persisted_hibernation_phase "$persisted_phase" \
    "$test_dir/archive-crash-$archive_phase-operation.json"
  if [ "$archive_phase" = lifecycle_effect_committed ]; then
    jq -e '.effective_state == "active" and .record.operation_lease == null and
      .record.archive != null' \
      "$test_dir/archive-crash-$archive_phase-operation.json" >/dev/null ||
      fail "archive lifecycle effect was not durable before its operation phase"
  fi
  archive_operation_id=$inspected_operation_id
  sleep 1.1
  queue_cmd archive --plan "$test_dir/plan.json" --queue jobs \
    --output "$archive_target" --operation-timeout-seconds 1 --execute \
    >"$test_dir/archive-resume-$archive_phase.json"
  jq -e --arg operation_id "$archive_operation_id" '
    .executed and .operation_id == $operation_id' \
    "$test_dir/archive-resume-$archive_phase.json" >/dev/null ||
    fail "archive retry changed operation ID after $archive_phase"
  inspect_persisted_hibernation_phase complete \
    "$test_dir/archive-complete-$archive_phase-operation.json"
  [ "$inspected_operation_id" = "$archive_operation_id" ] ||
    fail "archive completion replaced operation ID after $archive_phase"
  description=$(queue_cmd describe --plan "$test_dir/plan.json" --queue jobs)
  printf '%s' "$description" | jq -e '
    .primary.messages == 2 and .consumer.ack_pending == 0 and
    .pause.ingress == true and .pause.delivery == true' >/dev/null ||
    fail "archive recovery changed live resource accounting after $archive_phase"
}

crash_resume_delete_phase() {
  delete_phase=$1
  persisted_phase=$delete_phase
  delete_backup="$test_dir/delete-crash-$delete_phase-backup.json"
  delete_dry=$(queue_cmd delete --plan "$test_dir/plan.json" --queue jobs \
    --dlq delete --backup "$delete_backup" --allow-data-loss)
  delete_token=$(printf '%s' "$delete_dry" | jq -er '.confirmation_token')
  crash_log="$test_dir/delete-crash-$delete_phase.log"
  if [ "$delete_phase" = lifecycle_effect_committed ]; then
    persisted_phase=delete_verified
    if queue_cmd_fail_at_admin_stage delete_after_lifecycle_commit delete \
      --plan "$test_dir/plan.json" --queue jobs --dlq delete \
      --backup "$delete_backup" --allow-data-loss --generation gen-a \
      --confirm "$delete_token" --operation-timeout-seconds 1 --execute \
      >"$crash_log" 2>&1; then
      fail "delete unexpectedly passed crash seam $delete_phase"
    fi
    grep -F 'queue admin test failpoint returned at delete_after_lifecycle_commit' \
      "$crash_log" >/dev/null || fail "delete did not stop at phase $delete_phase"
  else
    if queue_cmd_fail_after_hibernation_phase "$delete_phase" delete \
      --plan "$test_dir/plan.json" --queue jobs --dlq delete \
      --backup "$delete_backup" --allow-data-loss --generation gen-a \
      --confirm "$delete_token" --operation-timeout-seconds 1 --execute \
      >"$crash_log" 2>&1; then
      fail "delete unexpectedly passed crash seam $delete_phase"
    fi
    grep -F "injected queue hibernation crash after phase $delete_phase" \
      "$crash_log" >/dev/null || fail "delete did not stop at phase $delete_phase"
  fi
  inspect_persisted_hibernation_phase "$persisted_phase" \
    "$test_dir/delete-crash-$delete_phase-operation.json"
  if [ "$delete_phase" = lifecycle_effect_committed ]; then
    jq -e '.effective_state == "hibernated" and .record.operation_lease == null and
      .record.archive != null' \
      "$test_dir/delete-crash-$delete_phase-operation.json" >/dev/null ||
      fail "delete lifecycle effect was not durable before its operation phase"
  fi
  delete_operation_id=$inspected_operation_id
  sleep 1.1
  queue_cmd delete --plan "$test_dir/plan.json" --queue jobs --dlq delete \
    --backup "$delete_backup" --allow-data-loss --generation gen-a \
    --confirm "$delete_token" --operation-timeout-seconds 1 --execute \
    >"$test_dir/delete-resume-$delete_phase.json"
  jq -e --arg operation_id "$delete_operation_id" '
    .deleted and .operation_id == $operation_id and
    (.remaining_resources | length == 0)' \
    "$test_dir/delete-resume-$delete_phase.json" >/dev/null ||
    fail "delete retry changed its ID or postcondition after $delete_phase"
  inspect_persisted_hibernation_phase complete \
    "$test_dir/delete-complete-$delete_phase-operation.json"
  [ "$inspected_operation_id" = "$delete_operation_id" ] ||
    fail "delete completion replaced operation ID after $delete_phase"
  jq -e '.effective_state == "hibernated"' \
    "$test_dir/delete-complete-$delete_phase-operation.json" >/dev/null ||
    fail "delete recovery did not commit hibernated after $delete_phase"
}

crash_resume_restore_phase() {
  restore_phase=$1
  restore_target=$2
  persisted_phase=$restore_phase
  crash_log="$test_dir/restore-crash-$restore_phase.log"
  if [ "$restore_phase" = lifecycle_effect_committed ]; then
    persisted_phase=materialization_verified
    if queue_cmd_fail_at_admin_stage restore_after_lifecycle_commit restore \
      --plan "$test_dir/plan.json" --queue jobs --archive "$restore_target" \
      --operation-timeout-seconds 1 --execute >"$crash_log" 2>&1; then
      fail "restore unexpectedly passed crash seam $restore_phase"
    fi
    grep -F 'queue admin test failpoint returned at restore_after_lifecycle_commit' \
      "$crash_log" >/dev/null || fail "restore did not stop at phase $restore_phase"
  else
    if queue_cmd_fail_after_hibernation_phase "$restore_phase" restore \
      --plan "$test_dir/plan.json" --queue jobs --archive "$restore_target" \
      --operation-timeout-seconds 1 --execute >"$crash_log" 2>&1; then
      fail "restore unexpectedly passed crash seam $restore_phase"
    fi
    grep -F "injected queue hibernation crash after phase $restore_phase" \
      "$crash_log" >/dev/null || fail "restore did not stop at phase $restore_phase"
  fi
  inspect_persisted_hibernation_phase "$persisted_phase" \
    "$test_dir/restore-crash-$restore_phase-operation.json"
  if [ "$restore_phase" = lifecycle_effect_committed ]; then
    jq -e '.effective_state == "active" and .record.operation_lease == null and
      .record.archive == null' \
      "$test_dir/restore-crash-$restore_phase-operation.json" >/dev/null ||
      fail "restore lifecycle effect was not durable before its operation phase"
  fi
  restore_operation_id=$inspected_operation_id
  sleep 1.1
  queue_cmd restore --plan "$test_dir/plan.json" --queue jobs \
    --archive "$restore_target" --operation-timeout-seconds 1 --execute \
    >"$test_dir/restore-resume-$restore_phase.json"
  jq -e --arg operation_id "$restore_operation_id" '
    .executed and .operation_id == $operation_id and (.restored | length == 2)' \
    "$test_dir/restore-resume-$restore_phase.json" >/dev/null ||
    fail "restore retry changed its ID or resource set after $restore_phase"
  inspect_persisted_hibernation_phase complete \
    "$test_dir/restore-complete-$restore_phase-operation.json"
  [ "$inspected_operation_id" = "$restore_operation_id" ] ||
    fail "restore completion replaced operation ID after $restore_phase"
  jq -e '.effective_state == "active" and .record.archive == null and
    .record.operation_lease == null' \
    "$test_dir/restore-complete-$restore_phase-operation.json" >/dev/null ||
    fail "restore recovery did not commit an unpinned active state after $restore_phase"
  wait_queue_replicas || fail "R3 resources did not converge after restore $restore_phase"
  description=$(queue_cmd describe --plan "$test_dir/plan.json" --queue jobs)
  [ "$(printf '%s' "$description" | jq -r '.primary.messages')" -eq "$archived_messages" ] ||
    fail "restore recovery changed archived accounting after $restore_phase"
}

start_node() {
  index=$1
  artifact_id=$2
  port=$((base_http_port + index - 1))
  failpoint=unused:return
  if [ "$index" -eq 1 ]; then
    failpoint="consumer_before_dispatch:jobs:wait-file=$dispatch_gate"
  fi
  CELLD_TEST_SCRIPT_PATH=$example_dir/index.js \
  CELLD_TEST_QUEUE_ARTIFACT_ID=$artifact_id \
  CELLD_TEST_QUEUE_BINDINGS=TASKS=jobs \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"jobs","max_batch_size":10,"max_batch_timeout":1,"max_retries":1}]' \
  CELLD_TEST_QUEUE_POLICIES='[{"queue":"jobs","max_bytes":10485760,"max_messages":10000,"lifecycle":{"observation_window_seconds":1}}]' \
  CELLD_NATS_URLS="$nats_urls" \
  CELLD_NATS_NAMESPACE=lifecycle-test \
  CELLD_NATS_REPLICAS=$replicas \
  CELLD_NATS_MODE=runtime \
  CELLD_QUEUE_DEPLOYMENT_GENERATION=gen-a \
  CELLD_QUEUE_TEST_FAILPOINT=$failpoint \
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

wait_runtime_control_snapshot() {
  ingress=$1
  delivery=$2
  revision=$3
  for attempt in $(seq 1 400); do
    state_a=$(curl -fsS "http://127.0.0.1:$base_http_port/__celld/queues/status" \
      2>/dev/null || echo '{}')
    state_b=$(curl -fsS "http://127.0.0.1:$((base_http_port + 1))/__celld/queues/status" \
      2>/dev/null || echo '{}')
    converged=$(printf '%s\n%s\n' "$state_a" "$state_b" | jq -s \
      --argjson ingress "$ingress" --argjson delivery "$delivery" --arg revision "$revision" \
      'length == 2 and all(.[];
        .pause.jobs.ingress == $ingress and .pause.jobs.delivery == $delivery and
        .active_consumer_revisions.jobs == $revision)' \
      2>/dev/null || true)
    [ "$converged" = true ] && return 0
    sleep 0.05
  done
  return 1
}

wait_runtime_revision() {
  revision=$1
  for attempt in $(seq 1 400); do
    state_a=$(curl -fsS "http://127.0.0.1:$base_http_port/__celld/queues/status" \
      2>/dev/null || echo '{}')
    state_b=$(curl -fsS "http://127.0.0.1:$((base_http_port + 1))/__celld/queues/status" \
      2>/dev/null || echo '{}')
    converged=$(printf '%s\n%s\n' "$state_a" "$state_b" | jq -sr \
      --arg revision "$revision" \
      'length == 2 and all(.[]; .active_consumer_revisions.jobs == $revision)' \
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
case "$scenario" in
  all|cutover|s3) ;;
  *) fail "CELLD_LIFECYCLE_SCENARIO must be all, cutover, or s3" ;;
esac

jq -n '[{queue:"jobs",max_bytes:10485760,max_messages:10000,lifecycle:{observation_window_seconds:1}}]' \
  >"$test_dir/policies.json"
jq -n '[{queue:"jobs",max_batch_size:10,max_batch_timeout:1,max_retries:1,artifact_id:"artifact-a"}]' \
  >"$test_dir/consumers.json"
"$celld_bin" queues plan --namespace lifecycle-test \
  --policies "$test_dir/policies.json" --consumers "$test_dir/consumers.json" \
  --replicas "$replicas" --generation gen-a >"$test_dir/plan.json"
jq '.[0].artifact_id = "artifact-b"' "$test_dir/consumers.json" \
  >"$test_dir/consumers-b.json"
"$celld_bin" queues plan --namespace lifecycle-test \
  --policies "$test_dir/policies.json" --consumers "$test_dir/consumers-b.json" \
  --replicas "$replicas" --generation gen-a >"$test_dir/plan-b.json"
jq '.[0].max_retries = 2' "$test_dir/consumers.json" \
  >"$test_dir/consumers-behavior.json"
"$celld_bin" queues plan --namespace lifecycle-test \
  --policies "$test_dir/policies.json" --consumers "$test_dir/consumers-behavior.json" \
  --replicas "$replicas" --generation gen-a >"$test_dir/plan-behavior.json"
jq '.[0].max_messages = 9999' "$test_dir/policies.json" \
  >"$test_dir/policies-topology.json"
"$celld_bin" queues plan --namespace lifecycle-test \
  --policies "$test_dir/policies-topology.json" --consumers "$test_dir/consumers.json" \
  --replicas "$replicas" --generation gen-a >"$test_dir/plan-topology.json"

revision_a=$(plan_revision "$test_dir/plan.json")
revision_b=$(plan_revision "$test_dir/plan-b.json")
revision_behavior=$(plan_revision "$test_dir/plan-behavior.json")
revision_topology=$(plan_revision "$test_dir/plan-topology.json")
[ "$revision_a" != "$revision_b" ] || fail "artifact change did not rotate consumer revision"
[ "$revision_a" != "$revision_behavior" ] ||
  fail "delivery behavior change did not rotate consumer revision"
[ "$revision_a" = "$revision_topology" ] ||
  fail "topology-only policy change rotated consumer revision"
shape_a=$(jq -cS 'del(.resources[].consumer.consumer_revision)' "$test_dir/plan.json")
shape_b=$(jq -cS 'del(.resources[].consumer.consumer_revision)' "$test_dir/plan-b.json")
[ "$shape_a" = "$shape_b" ] || fail "artifact change altered the resource plan"
evidence "revision identity: artifact and delivery changes rotate; topology-only changes do not"

dispatch_gate="$test_dir/dispatch-release"
: >"$dispatch_gate"
start_nats || fail "NATS did not start"
queue_cmd reconcile --plan "$test_dir/plan.json" >"$test_dir/reconcile.json"
wait_queue_replicas || fail "R3 queue replicas did not become current"
start_node 1 artifact-a || fail "revision A node did not start"
node_a=$started_pid
start_node 2 artifact-b || fail "revision B node did not start"
node_b=$started_pid
wait_runtime_revision "$revision_a" || fail "initial revision snapshot did not converge"
status_a=$(curl -fsS "http://127.0.0.1:$base_http_port/__celld/queues/status")
printf '%s' "$status_a" | jq -e --arg revision "$revision_a" '
  .active_consumer_revisions.jobs == $revision and
  (.control_snapshot_age_seconds.jobs | type == "number") and
  .control_snapshot_age_seconds.jobs >= 0' >/dev/null ||
  fail "queue status did not expose the observed revision and snapshot age"
metrics_a=$(curl -fsS "http://127.0.0.1:$base_http_port/__celld/metrics")
printf '%s\n' "$metrics_a" |
  grep -F "celld_queue_consumer_revision_info{queue=\"jobs\",revision=\"$revision_a\"} 1" \
    >/dev/null || fail "OpenMetrics did not expose the observed revision"
printf '%s\n' "$metrics_a" |
  grep -F 'celld_queue_control_snapshot_age_seconds{queue="jobs"}' >/dev/null ||
  fail "OpenMetrics did not expose control snapshot age"
evidence "observability: status and OpenMetrics expose the local revision and snapshot age"

batch=$(jq -nc '[range(0;40) | {sequence:.}]')
enqueue_batch "$base_http_port" "$batch" >/dev/null
wait_total 40 || fail "initial revision did not consume the queue"
[ "$(processed $((base_http_port + 1)))" -eq 0 ] ||
  fail "inactive revision consumed before handoff"

# Hold one claimed message at the real post-pull/pre-dispatch seam. Atomically
# observing delivery pause must make the final admission recheck NAK it without
# invoking the handler; resume then proves the message remained recoverable.
rm -f "$dispatch_gate" "$dispatch_gate.entered"
enqueue_batch "$base_http_port" '[{"fencedAfterPull":true}]' >/dev/null
for attempt in $(seq 1 400); do
  [ -f "$dispatch_gate.entered" ] && break
  sleep 0.05
done
[ -f "$dispatch_gate.entered" ] || fail "consumer did not reach pull-to-dispatch seam"
queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --delivery-only \
  --compatibility-immediate >/dev/null
wait_runtime_control_snapshot false true "$revision_a" ||
  fail "seam pause/revision snapshot did not converge atomically"
: >"$dispatch_gate"
sleep 0.25
[ "$(processed "$base_http_port")" -eq 40 ] ||
  fail "handler started after the paused snapshot was observed"
description=$(queue_cmd describe --plan "$test_dir/plan.json" --queue jobs)
[ "$(printf '%s' "$description" | jq -r '.primary.messages')" -ge 1 ] ||
  fail "fenced post-pull message was not recoverable"
queue_cmd resume --plan "$test_dir/plan.json" --queue jobs --delivery-only \
  --compatibility-immediate >/dev/null
wait_runtime_pause false false || fail "seam resume did not converge"
wait_total 41 || fail "fenced post-pull message did not redeliver"
metrics_after_fence=$(curl -fsS "http://127.0.0.1:$base_http_port/__celld/metrics")
printf '%s\n' "$metrics_after_fence" |
  grep -E '^celld_queue_consumer_ack_total\{queue="jobs",kind="nak",outcome="accepted"\} [1-9][0-9]*$' \
    >/dev/null || fail "fenced batch did not record a recoverable NAK"
evidence "dispatch fence: pause observed after pull prevented handler start and NAKed for redelivery"

handoff_base=41
if [ "$scenario" = all ]; then
  queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --ingress-only \
    --compatibility-immediate >/dev/null
  wait_runtime_pause true false || fail "ingress pause did not converge across runtime nodes"
  status=$(curl -sS -o "$test_dir/paused-response" -w '%{http_code}' -X POST \
    "http://127.0.0.1:$base_http_port/enqueue" \
    -H 'content-type: application/json' --data '{"paused":true}' || true)
  [ "$status" != 202 ] || fail "ingress pause accepted new work"

  queue_cmd resume --plan "$test_dir/plan.json" --queue jobs --ingress-only \
    --compatibility-immediate >/dev/null
  queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --delivery-only \
    --compatibility-immediate >/dev/null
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

  queue_cmd resume --plan "$test_dir/plan.json" --queue jobs --delivery-only \
    --compatibility-immediate >/dev/null
  wait_runtime_pause false false || fail "delivery resume did not converge across runtime nodes"
  wait_total 44 || fail "resumed delivery did not clear held work"
  handoff_base=44
fi

count_a=$(processed "$base_http_port")
queue_cmd handoff --plan "$test_dir/plan.json" --queue jobs \
  --from-revision "$revision_a" --to-revision "$revision_b" --timeout-seconds 30 \
  --compatibility-immediate >/dev/null
wait_runtime_revision "$revision_b" || fail "consumer handoff did not converge across runtime nodes"
batch=$(jq -nc '[range(0;20) | {afterHandoff:.}]')
enqueue_batch "$((base_http_port + 1))" "$batch" >/dev/null
wait_total $((handoff_base + 20)) || fail "new revision did not consume after handoff"
[ "$(processed "$base_http_port")" -eq "$count_a" ] ||
  fail "old revision consumed after handoff"
metrics_b=$(curl -fsS "http://127.0.0.1:$base_http_port/__celld/metrics")
printf '%s\n' "$metrics_b" |
  grep -F "celld_queue_consumer_revision_info{queue=\"jobs\",revision=\"$revision_b\"} 1" \
    >/dev/null || fail "OpenMetrics did not move to the handed-off revision"
evidence "handoff: both nodes observed revision B, only revision B dispatched new work"

if [ "$scenario" = cutover ]; then
  echo "Queue cutover fence example succeeded."
  exit 0
fi

queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --delivery-only \
  --compatibility-immediate >/dev/null
wait_runtime_pause false true || fail "archive delivery pause did not converge"
enqueue_batch "$((base_http_port + 1))" \
  '[{"archiveMessage":1},{"archiveMessage":2}]' >/dev/null
queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --ingress-only \
  --compatibility-immediate >/dev/null
wait_runtime_pause true true || fail "archive ingress pause did not converge"
wait_archive_ready 2 || fail "archive fixture did not reach a settled paused state"
archive_dry=$(queue_cmd archive --plan "$test_dir/plan.json" --queue jobs \
  --output "$archive_target")
[ "$(printf '%s' "$archive_dry" | jq -r '.executed')" = false ] ||
  fail "archive was not dry-run by default"
if [ "$scenario" = s3 ]; then
  case "$archive_target" in
    s3://*/*) ;;
    *) fail "s3 scenario requires CELLD_LIFECYCLE_ARCHIVE_TARGET=s3://BUCKET/PREFIX" ;;
  esac
  s3_fault_control=${CELLD_LIFECYCLE_S3_FAULT_CONTROL:?s3 scenario requires CELLD_LIFECYCLE_S3_FAULT_CONTROL}
  s3_mc_alias=${CELLD_LIFECYCLE_S3_MC_ALIAS:?s3 scenario requires CELLD_LIFECYCLE_S3_MC_ALIAS}
  s3_mc_bin=${CELLD_LIFECYCLE_MC_BIN:-mc}
  s3_object_root=$s3_mc_alias/${archive_target#s3://}
  s3_crash_log="$test_dir/s3-archive-before-manifest.log"
  if queue_cmd_fail_after_hibernation_phase dlq_archived archive \
    --plan "$test_dir/plan.json" --queue jobs --output "$archive_target" \
    --operation-timeout-seconds 1 --execute >"$s3_crash_log" 2>&1; then
    fail "S3 archive unexpectedly passed the pre-manifest crash seam"
  fi
  grep -F "injected queue hibernation crash after phase dlq_archived" \
    "$s3_crash_log" >/dev/null || fail "S3 archive did not stop before its manifest"
  inspect_persisted_hibernation_phase dlq_archived \
    "$test_dir/s3-archive-before-manifest-operation.json"
  s3_operation_id=$inspected_operation_id
  if "$s3_mc_bin" stat "$s3_object_root/manifest.json" >/dev/null 2>&1; then
    fail "S3 manifest became visible before archive verification"
  fi

  curl -fsS -X POST "$s3_fault_control/fault" \
    -H 'content-type: application/json' \
    --data '{"severed":true,"closeExisting":true}' >/dev/null
  sleep 1.1
  if queue_cmd archive --plan "$test_dir/plan.json" --queue jobs \
    --output "$archive_target" --operation-timeout-seconds 1 --execute \
    >"$test_dir/s3-archive-outage.log" 2>&1; then
    fail "S3 archive succeeded while the object-store path was severed"
  fi
  inspect_persisted_hibernation_phase dlq_archived \
    "$test_dir/s3-archive-outage-operation.json"
  [ "$inspected_operation_id" = "$s3_operation_id" ] ||
    fail "S3 outage replaced the resumable archive operation"
  jq -e '.operation.record.lease.generation >= 2' \
    "$test_dir/s3-archive-outage-operation.json" >/dev/null ||
    fail "S3 outage did not persist expired-lease takeover"
  if "$s3_mc_bin" stat "$s3_object_root/manifest.json" >/dev/null 2>&1; then
    fail "S3 outage exposed a partial archive manifest"
  fi

  curl -fsS -X POST "$s3_fault_control/fault" \
    -H 'content-type: application/json' \
    --data '{"severed":false,"blackhole":false,"delayMs":0,"dropEvery":0,"closeExisting":true}' \
    >/dev/null
  sleep 1.1
  queue_cmd archive --plan "$test_dir/plan.json" --queue jobs \
    --output "$archive_target" --operation-timeout-seconds 1 --execute \
    >"$test_dir/s3-archive-resume.json"
  jq -e --arg operation_id "$s3_operation_id" '
    .executed and .operation_id == $operation_id and .primary_bytes > 0 and .dlq_bytes > 0' \
    "$test_dir/s3-archive-resume.json" >/dev/null ||
    fail "S3 archive did not resume with the original operation"
  inspect_persisted_hibernation_phase complete \
    "$test_dir/s3-archive-complete-operation.json"
  [ "$inspected_operation_id" = "$s3_operation_id" ] ||
    fail "S3 archive completion replaced its operation ID"
  "$s3_mc_bin" stat "$s3_object_root/manifest.json" >/dev/null ||
    fail "S3 archive did not publish its manifest last"
  archived_messages=$("$s3_mc_bin" cat "$s3_object_root/manifest.json" |
    jq -er '.primary.state.messages')
  [ "$archived_messages" -eq 2 ] || fail "S3 manifest recorded incorrect queue accounting"

  s3_delete_dry=$(queue_cmd delete --plan "$test_dir/plan.json" --queue jobs \
    --dlq delete --backup "$test_dir/s3-dlq-backup.json" --allow-data-loss)
  s3_delete_token=$(printf '%s' "$s3_delete_dry" | jq -er '.confirmation_token')
  queue_cmd delete --plan "$test_dir/plan.json" --queue jobs --dlq delete \
    --backup "$test_dir/s3-dlq-backup.json" --allow-data-loss \
    --generation gen-a --confirm "$s3_delete_token" --execute \
    >"$test_dir/s3-delete.json"
  jq -e '.deleted and (.remaining_resources | length == 0)' \
    "$test_dir/s3-delete.json" >/dev/null || fail "S3-backed deletion postcondition failed"
  queue_cmd restore --plan "$test_dir/plan.json" --queue jobs \
    --archive "$archive_target" --execute >"$test_dir/s3-restore.json"
  jq -e '.executed and (.restored | length == 2)' \
    "$test_dir/s3-restore.json" >/dev/null || fail "S3 restore did not recreate both streams"
  description=$(queue_cmd describe --plan "$test_dir/plan.json" --queue jobs)
  [ "$(printf '%s' "$description" | jq -r '.primary.messages')" -eq "$archived_messages" ] ||
    fail "S3 restore changed archived message accounting"
  queue_cmd lifecycle-describe --plan "$test_dir/plan.json" --queue jobs \
    >"$test_dir/s3-restored-lifecycle.json"
  jq -e '.effective_state == "active" and .record.archive == null and
    .record.operation_lease == null and .operation.record.phase == "complete"' \
    "$test_dir/s3-restored-lifecycle.json" >/dev/null ||
    fail "S3 restore did not commit an unpinned active lifecycle state"
  evidence "S3 archive: immutable objects, manifest-last publication, outage takeover, delete, and restore passed"
  echo "Queue S3 hibernation tests succeeded."
  exit 0
fi
for archive_phase in lifecycle_claimed primary_archived dlq_archived \
  manifest_sealed archive_verified lifecycle_effect_committed \
  lifecycle_committed complete; do
  crash_resume_archive_phase "$archive_phase"
done
evidence "archive recovery: every durable phase and lifecycle effect/record handoff resumed with one operation ID and unchanged live accounting"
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
corrupt_chunk=$(jq -r '.primary.chunks[0].key // empty' \
  "$test_dir/jobs-archive-corrupt/manifest.json")
[ -n "$corrupt_chunk" ] && [ -f "$test_dir/jobs-archive-corrupt/$corrupt_chunk" ] ||
  fail "archive manifest did not identify a primary chunk to corrupt"
printf x >>"$test_dir/jobs-archive-corrupt/$corrupt_chunk"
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

queue_cmd resume --plan "$test_dir/plan.json" --queue jobs \
  --compatibility-immediate >/dev/null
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
  --compatibility-immediate \
  >"$test_dir/drain.json"
jq -e '.drained and .messages == 0 and .pending == 0 and .ack_pending == 0' \
  "$test_dir/drain.json" >/dev/null || fail "drain reported incorrect counters"
queue_cmd pause --plan "$test_dir/plan.json" --queue jobs --delivery-only \
  --compatibility-immediate >/dev/null
wait_runtime_pause true true || fail "pre-delete delivery pause did not converge"

queue_cmd list --plan "$test_dir/plan.json" --json >"$test_dir/list.json"
jq -e 'length == 1 and .[0].logical_queue == "jobs"' "$test_dir/list.json" >/dev/null ||
  fail "logical inventory did not resolve exact resources"
dry=$(queue_cmd delete --plan "$test_dir/plan.json" --queue jobs --dlq delete \
  --backup "$test_dir/dlq-backup.json")
[ "$(printf '%s' "$dry" | jq -r '.dry_run')" = true ] ||
  fail "delete was not dry-run by default"
if queue_cmd delete --plan "$test_dir/plan.json" --queue jobs --dlq delete \
  --backup "$test_dir/dlq-backup.json" --allow-data-loss \
  --generation gen-a --confirm stale --execute \
  >/dev/null 2>&1; then
  fail "delete accepted a stale confirmation token"
fi

for delete_phase in lifecycle_claimed consumer_deleted primary_deleted \
  dlq_disposed delete_verified lifecycle_effect_committed \
  lifecycle_committed complete; do
  case "$delete_phase" in
    lifecycle_claimed) restore_phase=archive_verified ;;
    consumer_deleted) restore_phase=lifecycle_claimed ;;
    primary_deleted) restore_phase=primary_restored ;;
    dlq_disposed) restore_phase=dlq_restored ;;
    delete_verified) restore_phase=materialization_verified ;;
    lifecycle_effect_committed) restore_phase=lifecycle_effect_committed ;;
    lifecycle_committed) restore_phase=lifecycle_committed ;;
    complete) restore_phase=complete ;;
  esac
  phase_archive="$test_dir/jobs-archive"
  if [ "$delete_phase" != lifecycle_claimed ]; then
    phase_archive="$test_dir/delete-restore-$delete_phase-archive"
    queue_cmd archive --plan "$test_dir/plan.json" --queue jobs \
      --output "$phase_archive" --execute \
      >"$test_dir/delete-restore-$delete_phase-archive.json"
    jq -e '.executed and .manifest_sha256 != null' \
      "$test_dir/delete-restore-$delete_phase-archive.json" >/dev/null ||
      fail "delete/restore fixture did not create a fresh archive for $delete_phase"
  fi
  crash_resume_delete_phase "$delete_phase"
  [ -s "$test_dir/delete-crash-$delete_phase-backup.json" ] ||
    fail "delete did not preserve its immutable DLQ backup at $delete_phase"
  if [ "$delete_phase" = lifecycle_claimed ]; then
    restore_dry=$(queue_cmd restore --plan "$test_dir/plan.json" --queue jobs \
      --archive "$phase_archive")
    [ "$(printf '%s' "$restore_dry" | jq -r '.executed')" = false ] ||
      fail "restore was not dry-run by default"
  fi
  crash_resume_restore_phase "$restore_phase" "$phase_archive"
done
evidence "delete/restore recovery: every durable phase and lifecycle effect/record handoff resumed idempotently with exact resources and accounting"

wait_runtime_pause true true || fail "restored pause state did not converge"
queue_cmd resume --plan "$test_dir/plan.json" --queue jobs \
  --compatibility-immediate >/dev/null
wait_runtime_pause false false || fail "restored queue resume did not converge"
wait_total $((65 + archived_messages)) || fail "restored primary backlog was not consumable"

# Authorize deletion, stop immediately after the lifecycle CAS, then reconcile
# a new deployment generation before the first destructive phase. The durable
# guard must leave both stream and consumer intact and make the old operation
# non-resumable.
queue_cmd pause --plan "$test_dir/plan.json" --queue jobs \
  --compatibility-immediate >/dev/null
wait_runtime_pause true true || fail "stale-generation fixture pause did not converge"
stale_archive="$test_dir/stale-generation-archive"
queue_cmd archive --plan "$test_dir/plan.json" --queue jobs \
  --output "$stale_archive" --execute >"$test_dir/stale-generation-archive.json"
stale_delete_dry=$(queue_cmd delete --plan "$test_dir/plan.json" --queue jobs \
  --dlq delete --backup "$test_dir/stale-generation-dlq-backup.json")
stale_delete_token=$(printf '%s' "$stale_delete_dry" | jq -er '.confirmation_token')
if queue_cmd_fail_after_hibernation_phase lifecycle_claimed delete \
  --plan "$test_dir/plan.json" --queue jobs --dlq delete \
  --backup "$test_dir/stale-generation-dlq-backup.json" \
  --generation gen-a --confirm "$stale_delete_token" \
  --operation-timeout-seconds 30 --execute \
  >"$test_dir/stale-generation-delete.log" 2>&1; then
  fail "stale-generation delete passed its pre-destructive crash seam"
fi
grep -F 'injected queue hibernation crash after phase lifecycle_claimed' \
  "$test_dir/stale-generation-delete.log" >/dev/null ||
  fail "stale-generation delete did not stop after authorization"
queue_cmd lifecycle-describe --plan "$test_dir/plan.json" --queue jobs \
  >"$test_dir/stale-generation-authorized.json"
stale_operation_id=$(jq -er '.operation.record.operation_id' \
  "$test_dir/stale-generation-authorized.json")
jq -e '.effective_state == "archiving" and
  .operation.record.phase == "lifecycle_claimed"' \
  "$test_dir/stale-generation-authorized.json" >/dev/null ||
  fail "stale-generation fixture did not persist exact delete authorization"

"$celld_bin" queues plan --namespace lifecycle-test \
  --policies "$test_dir/policies.json" --consumers "$test_dir/consumers.json" \
  --replicas "$replicas" --generation gen-b \
  >"$test_dir/plan-generation-b.json"
queue_cmd reconcile --plan "$test_dir/plan-generation-b.json" \
  >"$test_dir/stale-generation-reconcile.json"
queue_cmd describe --plan "$test_dir/plan-generation-b.json" --queue jobs \
  >"$test_dir/stale-generation-resources.json"
jq -e '.primary.messages == 0 and .consumer.present == true' \
  "$test_dir/stale-generation-resources.json" >/dev/null ||
  fail "plan-generation change performed destructive queue work"
if queue_cmd delete --plan "$test_dir/plan.json" --queue jobs --dlq delete \
  --backup "$test_dir/stale-generation-dlq-backup.json" \
  --generation gen-a --confirm "$stale_delete_token" \
  --operation-timeout-seconds 1 --execute \
  >"$test_dir/stale-generation-resume.log" 2>&1; then
  fail "old delete authorization resumed after lifecycle generation changed"
fi
queue_cmd lifecycle-describe --plan "$test_dir/plan-generation-b.json" --queue jobs \
  >"$test_dir/stale-generation-final.json"
jq -e --arg operation_id "$stale_operation_id" '
  .effective_state == "repair_required" and
  .operation.record_status == "valid" and
  .operation.record.operation_id == $operation_id and
  .operation.record.phase == "lifecycle_claimed"' \
  "$test_dir/stale-generation-final.json" >/dev/null ||
  fail "generation change did not retain fail-closed delete evidence"
evidence "generation changed after delete authorization and before any resource deletion"

echo "Queue lifecycle tests succeeded."
