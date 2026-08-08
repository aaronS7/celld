#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
nats_bin=${NATS_SERVER_BIN:-nats-server}
test_dir=$(mktemp -d)
nats_port=${CELLD_OUTBOX_NATS_PORT:-14722}
http_port=${CELLD_OUTBOX_PORT:-19187}
nats_pid=
celld_pid=
nats_generation=0

cleanup() {
  if [ -n "$celld_pid" ]; then kill "$celld_pid" 2>/dev/null || true; fi
  if [ -n "$celld_pid" ]; then wait "$celld_pid" 2>/dev/null || true; fi
  if [ -n "$nats_pid" ]; then kill "$nats_pid" 2>/dev/null || true; fi
  if [ -n "$nats_pid" ]; then wait "$nats_pid" 2>/dev/null || true; fi
  if [ "${CELLD_KEEP_TEST_DIR:-0}" = 1 ]; then
    echo "Preserved workflow test directory: $test_dir" >&2
  else
    rm -rf -- "$test_dir"
  fi
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  sed -n '1,260p' "$test_dir/celld.log" >&2 2>/dev/null || true
  for log in "$test_dir"/nats-*.log; do
    [ -f "$log" ] && sed -n '1,160p' "$log" >&2 || true
  done
  exit 1
}

start_celld() {
  CELLD_TEST_SCRIPT_PATH=$example_dir/index.js \
  CELLD_TEST_DO_CLASSES=Workflow,WorkflowReconciler \
  CELLD_TEST_DO_BINDINGS=WORKFLOWS=Workflow,RECONCILER=WorkflowReconciler \
  CELLD_TEST_QUEUE_BINDINGS=TASKS=workflow-jobs \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"workflow-jobs","max_batch_size":1,"max_batch_timeout":1,"max_retries":5}]' \
  CELLD_TEST_QUEUE_POLICIES='[{"queue":"workflow-jobs","max_bytes":1073741824,"max_messages":1000000,"max_age_seconds":604800}]' \
  CELLD_TEST_BUCKET=${CELLD_WORKFLOW_TEST_BUCKET:-} \
  CELLD_TEST_DATA_DIR=$test_dir/celld-data \
  CELLD_NODE=workflow-test-node \
  CELLD_NATS_URLS="nats://127.0.0.1:$nats_port" \
  CELLD_NATS_NAMESPACE=outbox-test \
  CELLD_NATS_REPLICAS=1 \
  CELLD_NATS_ALLOW_INSECURE=on \
  CELLD_OUTPUT_GATE=${CELLD_WORKFLOW_OUTPUT_GATE:-0} \
  CELLD_WORKERS=2 \
  RUST_LOG=celld=warn \
  "$celld_bin" --listen "127.0.0.1:$http_port" >"$test_dir/celld.log" 2>&1 &
  celld_pid=$!
  for attempt in $(seq 1 400); do
    curl -fsS "http://127.0.0.1:$http_port/__celld/ready" >/dev/null 2>&1 && return 0
    kill -0 "$celld_pid" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

start_nats() {
  nats_generation=$((nats_generation + 1))
  "$nats_bin" -js -a 127.0.0.1 -p "$nats_port" \
    -sd "$test_dir/jetstream" >"$test_dir/nats-$nats_generation.log" 2>&1 &
  nats_pid=$!
  for attempt in $(seq 1 200); do
    grep -q "Server is ready" "$test_dir/nats-$nats_generation.log" 2>/dev/null && return 0
    kill -0 "$nats_pid" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

stop_nats() {
  if [ -n "$nats_pid" ]; then kill "$nats_pid" 2>/dev/null || true; fi
  if [ -n "$nats_pid" ]; then wait "$nats_pid" 2>/dev/null || true; fi
  nats_pid=
}

post() {
  path=$1
  body=$2
  curl -fsS -X POST "http://127.0.0.1:$http_port$path?workflowId=test" \
    -H 'content-type: application/json' --data "$body"
}

bucket_fault() {
  [ -n "${CELLD_WORKFLOW_S3_FAULT_CONTROL:-}" ] || return 0
  curl -fsS -X POST "$CELLD_WORKFLOW_S3_FAULT_CONTROL/fault" \
    -H 'content-type: application/json' --data "$1" >/dev/null
}

create_job() {
  response=$(post /jobs "$1")
  printf '%s' "$response" | jq -er '.jobId'
}

wait_completed() {
  job_id=$1
  for attempt in $(seq 1 600); do
    state=$(curl -fsS \
      "http://127.0.0.1:$http_port/jobs/$job_id?workflowId=test" 2>/dev/null || true)
    status=$(printf '%s' "$state" | jq -r '.status // ""' 2>/dev/null || true)
    [ "$status" = completed ] && return 0
    sleep 0.05
  done
  return 1
}

workflow_status() {
  curl -fsS "http://127.0.0.1:$http_port/status?workflowId=test"
}

workflow_ltx_count() {
  scope=$1
  if [ -z "${CELLD_WORKFLOW_LTX_ROOT:-}" ]; then
    echo 0
    return
  fi
  "${CELLD_WORKFLOW_MC_BIN:-mc}" find \
    "$CELLD_WORKFLOW_LTX_ROOT/cells/$scope/ltx" --name '*.ltx' | wc -l
}

if [ ! -x "$celld_bin" ]; then fail "build celld first"; fi
for command in "$nats_bin" jq curl; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done

start_nats || fail "NATS did not start"
start_celld || fail "workflow celld did not start"

job_id=$(create_job '{"kind":"normal"}')
wait_completed "$job_id" || fail "ordinary outbox job did not complete"
baseline=$(workflow_status | jq -r '.inboxDeliveries')
[ "$baseline" -eq 1 ] || fail "ordinary job did not have exactly one inbox delivery"

idle_status=$(workflow_status)
idle_changes=$(printf '%s' "$idle_status" | jq -er '.sqliteChanges')
workflow_scope=$(printf '%s' "$idle_status" | jq -er '.cellScope')
idle_ltx=$(workflow_ltx_count "$workflow_scope")
idle_reconcile=$(post /reconcile-overdue '{}')
[ "$(printf '%s' "$idle_reconcile" | jq -r '.active')" = false ] ||
  fail "completed workflow remained active during idle reconciliation"
[ "$(printf '%s' "$idle_reconcile" | jq -r \
  '[.expiredLeases,.redriven,.recreatedIntent] | add')" -eq 0 ] ||
  fail "idle reconciliation repaired nonexistent work"
[ "$(printf '%s' "$idle_reconcile" | jq -r '.alarmRearmed')" = false ] ||
  fail "idle reconciliation rewrote the workflow alarm"
[ "$(workflow_status | jq -er '.sqliteChanges')" -eq "$idle_changes" ] ||
  fail "idle reconciliation mutated workflow SQLite state"
[ "$(workflow_ltx_count "$workflow_scope")" -eq "$idle_ltx" ] ||
  fail "idle reconciliation uploaded a workflow LTX object"

if [ -n "${CELLD_WORKFLOW_S3_FAULT_CONTROL:-}" ]; then
  bucket_fault '{"delayMs":75}'
  job_id=$(create_job '{"kind":"slow-bucket"}')
  wait_completed "$job_id" || fail "workflow did not complete through a slow bucket"
  bucket_fault '{"delayMs":0}'
fi

runs_before=$(curl -fsS "http://127.0.0.1:$http_port/reconciler/status" |
  jq -r '.alarmRuns')
post /failpoint '{"name":"skip_alarm"}' >/dev/null
job_id=$(create_job '{"kind":"independent-reconcile"}')
wait_completed "$job_id" || fail "independent reconciler did not recover a missing alarm"
runs_after=$(curl -fsS "http://127.0.0.1:$http_port/reconciler/status" |
  jq -r '.alarmRuns')
[ "$runs_after" -gt "$runs_before" ] || fail "independent reconciler did not run"
baseline=$(workflow_status | jq -r '.inboxDeliveries')

job_id=$(create_job '{"kind":"ack-loss","failAfterCommitOnce":true}')
wait_completed "$job_id" || fail "post-commit response-loss job did not complete"
for attempt in $(seq 1 200); do
  deliveries=$(workflow_status | jq -r '.inboxDeliveries')
  [ "$deliveries" -ge $((baseline + 2)) ] && break
  sleep 0.05
done
[ "$deliveries" -eq $((baseline + 2)) ] ||
  fail "inbox did not suppress exactly one post-commit redelivery"
baseline=$deliveries

post /failpoint '{"name":"after_publish"}' >/dev/null
attempts_before=$(workflow_status | jq -r '.outboxAttempts')
job_id=$(create_job '{"kind":"ambiguous-publish"}')
wait_completed "$job_id" || fail "ambiguous publish retry did not complete"
for attempt in $(seq 1 200); do
  state=$(workflow_status)
  attempts=$(printf '%s' "$state" | jq -r '.outboxAttempts')
  pending=$(printf '%s' "$state" | jq '[.outbox[] | select(.state == "pending") | .count] | add // 0')
  [ "$attempts" -gt "$attempts_before" ] && [ "$pending" -eq 0 ] && break
  sleep 0.05
done
[ "$attempts" -gt "$attempts_before" ] || fail "outbox did not record ambiguous retry"
deliveries=$(workflow_status | jq -r '.inboxDeliveries')
[ "$deliveries" -eq $((baseline + 1)) ] ||
  fail "stable transport ID did not deduplicate the ambiguous retry"
baseline=$deliveries

duplicate_response=$(post /jobs '{"kind":"logical-original"}')
duplicate_job=$(printf '%s' "$duplicate_response" | jq -er '.jobId')
duplicate_event=$(printf '%s' "$duplicate_response" | jq -er '.eventId')
wait_completed "$duplicate_job" || fail "logical duplicate source job did not complete"
baseline=$(workflow_status | jq -r '.inboxDeliveries')
post /republish "$(jq -nc --arg event "$duplicate_event" --arg job "$duplicate_job" '
  {schemaVersion:1,eventId:$event,eventType:"job.ready",workflowId:"test",
   jobId:$job,jobVersion:1,input:{kind:"logical-tamper"}}')" >/dev/null
for attempt in $(seq 1 200); do
  deliveries=$(workflow_status | jq -r '.inboxDeliveries')
  [ "$deliveries" -ge $((baseline + 1)) ] && break
  sleep 0.05
done
[ "$deliveries" -eq $((baseline + 1)) ] ||
  fail "logical duplicate with a new transport ID was not observed once"
result_kind=$(curl -fsS \
  "http://127.0.0.1:$http_port/jobs/$duplicate_job?workflowId=test" |
  jq -r '.result.processed.kind')
[ "$result_kind" = logical-original ] || fail "logical duplicate repeated the job transition"

fence_response=$(post /jobs '{"kind":"old-attempt","delayMs":3000}')
fence_job=$(printf '%s' "$fence_response" | jq -er '.jobId')
fence_event=$(printf '%s' "$fence_response" | jq -er '.eventId')
for attempt in $(seq 1 200); do
  status=$(curl -fsS \
    "http://127.0.0.1:$http_port/jobs/$fence_job?workflowId=test" 2>/dev/null || true)
  [ "$(printf '%s' "$status" | jq -r '.status // ""')" = running ] && break
  sleep 0.05
done
[ "$(printf '%s' "$status" | jq -r '.status // ""')" = running ] ||
  fail "old fenced attempt did not start"
post /expire-lease "$(jq -nc --arg event "$fence_event" --arg job "$fence_job" \
  '{eventId:$event,jobId:$job}')" >/dev/null
post /events "$(jq -nc --arg event "$fence_event" --arg job "$fence_job" '
  {schemaVersion:1,eventId:$event,eventType:"job.ready",workflowId:"test",
   jobId:$job,jobVersion:1,input:{kind:"new-attempt"}}')" >/dev/null
wait_completed "$fence_job" || fail "replacement fenced attempt did not complete"
result_kind=$(curl -fsS \
  "http://127.0.0.1:$http_port/jobs/$fence_job?workflowId=test" |
  jq -r '.result.processed.kind')
[ "$result_kind" = new-attempt ] || fail "expired attempt overwrote the fenced result"
sleep 3
result_kind=$(curl -fsS \
  "http://127.0.0.1:$http_port/jobs/$fence_job?workflowId=test" |
  jq -r '.result.processed.kind')
[ "$result_kind" = new-attempt ] || fail "late fenced completion changed the result"

post /failpoint '{"name":"before_publish"}' >/dev/null
job_id=$(create_job '{"kind":"publisher-crash"}')
sleep 0.25
kill -9 "$celld_pid"
wait "$celld_pid" 2>/dev/null || true
celld_pid=
if [ "${CELLD_WORKFLOW_FORCE_BUCKET_RESTORE:-0}" = 1 ]; then
  mv "$test_dir/celld-data" "$test_dir/celld-data-before-restore"
fi
start_celld || fail "workflow celld did not restart"
workflow_status >/dev/null
wait_completed "$job_id" || fail "pending outbox job did not recover after process death"

pending=$(workflow_status |
  jq '[.outbox[] | select(.state == "pending") | .count] | add // 0')
[ "$pending" -eq 0 ] || fail "outbox retained pending work after recovery"

post /failpoint '{"name":"hold_events"}' >/dev/null
loss_response=$(post /jobs '{"kind":"total-nats-loss"}')
loss_job=$(printf '%s' "$loss_response" | jq -er '.jobId')
loss_event=$(printf '%s' "$loss_response" | jq -er '.eventId')
for attempt in $(seq 1 200); do
  outbox=$(curl -fsS \
    "http://127.0.0.1:$http_port/outbox/$loss_event?workflowId=test" 2>/dev/null || true)
  [ "$(printf '%s' "$outbox" | jq -r '.state // ""')" = published ] && break
  sleep 0.05
done
[ "$(printf '%s' "$outbox" | jq -r '.state // ""')" = published ] ||
  fail "NATS-loss job was not durably published before the fault"
terminal_deliveries=$(workflow_status | jq -r '.inboxDeliveries')
kill -9 "$celld_pid"
wait "$celld_pid" 2>/dev/null || true
celld_pid=
stop_nats
mv "$test_dir/jetstream" "$test_dir/jetstream-before-total-loss"
start_nats || fail "empty NATS replacement did not start"
if [ -n "${CELLD_WORKFLOW_S3_FAULT_CONTROL:-}" ]; then
  bucket_fault '{"severed":true,"closeExisting":true}'
  if start_celld; then
    fail "celld became ready while its authoritative bucket was unavailable"
  fi
  if [ -n "$celld_pid" ] && kill -0 "$celld_pid" 2>/dev/null; then
    kill -9 "$celld_pid" 2>/dev/null || true
    wait "$celld_pid" 2>/dev/null || true
  fi
  celld_pid=
  bucket_fault '{"severed":false}'
fi
start_celld || fail "celld did not start against the empty NATS replacement"
post /failpoint '{"name":"hold_events","enabled":false}' >/dev/null
post /reconcile '{"redrivePublished":true}' >/dev/null
wait_completed "$loss_job" || fail "authoritative state did not reconstruct lost NATS work"
deliveries=$(workflow_status | jq -r '.inboxDeliveries')
[ "$deliveries" -eq $((terminal_deliveries + 1)) ] ||
  fail "total NATS reconstruction repeated terminal workflow effects"

echo "Transactional outbox and inbox tests succeeded."
