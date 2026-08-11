#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
nats_bin=${NATS_SERVER_BIN:-nats-server}
http_port=${CELLD_DEMO_PORT:-18787}
nats_port=${CELLD_DEMO_NATS_PORT:-14222}
nats_monitor_port=${CELLD_DEMO_NATS_MONITOR_PORT:-18222}
demo_dir=$(mktemp -d)
nats_log=$demo_dir/nats.log
celld_log=$demo_dir/celld.log

cleanup() {
  if [ -n "${celld_pid:-}" ]; then kill "$celld_pid" 2>/dev/null || true; fi
  if [ -n "${nats_pid:-}" ]; then kill "$nats_pid" 2>/dev/null || true; fi
  wait "${celld_pid:-}" 2>/dev/null || true
  wait "${nats_pid:-}" 2>/dev/null || true
  rm -rf -- "$demo_dir"
}
trap cleanup EXIT INT TERM

if [ ! -x "$celld_bin" ]; then
  echo "Build celld first: cargo build -p celld" >&2
  exit 1
fi
if ! command -v "$nats_bin" >/dev/null 2>&1; then
  echo "nats-server is required; set NATS_SERVER_BIN to its path" >&2
  exit 1
fi
if ! command -v jq >/dev/null 2>&1; then
  echo "jq is required by the queue hardening checks" >&2
  exit 1
fi

"$nats_bin" -js -a 127.0.0.1 -p "$nats_port" -m "$nats_monitor_port" \
  -sd "$demo_dir/jetstream" >"$nats_log" 2>&1 &
nats_pid=$!

attempt=0
until grep -q "Server is ready" "$nats_log" 2>/dev/null; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 100 ] || ! kill -0 "$nats_pid" 2>/dev/null; then
    echo "nats-server did not start" >&2
    sed -n '1,200p' "$nats_log" >&2
    exit 1
  fi
  sleep 0.1
done

processed_invoice_count() {
  invoice=$1
  curl -fsS "http://127.0.0.1:$http_port/processed" | jq -r \
    --arg invoice "$invoice" \
    '[.[] | select(.body.input.invoice == $invoice)] | length'
}

wait_processed_invoice() {
  invoice=$1
  expected=${2:-1}
  for attempt in $(seq 1 120); do
    count=$(processed_invoice_count "$invoice" 2>/dev/null || echo 0)
    if [ "$count" -ge "$expected" ]; then return 0; fi
    sleep 0.1
  done
  return 1
}

queue_consumers='[{"queue":"invoice-analysis-v3","max_batch_size":10,"max_batch_timeout":1,"max_retries":3},{"queue":"expiry-test","max_batch_size":10,"max_batch_timeout":1,"max_retries":3}]'
queue_policies='[{"queue":"invoice-analysis-v3","max_bytes":67108864,"max_messages":10000,"lifecycle":{"idle_after_seconds":60,"observation_window_seconds":1,"stable_observations":3,"archive_enabled":false,"archive_after_seconds":604800}},{"queue":"capacity-test","max_bytes":1048576,"max_messages":4,"lifecycle":{"idle_after_seconds":60,"observation_window_seconds":1,"stable_observations":3,"archive_enabled":false,"archive_after_seconds":604800}},{"queue":"expiry-test","max_bytes":10485760,"max_messages":10000,"max_age_seconds":60,"lifecycle":{"idle_after_seconds":60,"observation_window_seconds":1,"stable_observations":3,"archive_enabled":false,"archive_after_seconds":604800}}]'
printf '%s\n' "$queue_policies" >"$demo_dir/policies.json"
printf '%s\n' "$queue_consumers" | jq '[.[] + {artifact_id:"demo-artifact"}]' \
  >"$demo_dir/consumers.json"
"$celld_bin" queues plan --namespace celld-demo \
  --policies "$demo_dir/policies.json" --consumers "$demo_dir/consumers.json" \
  --replicas 1 --generation demo >"$demo_dir/plan.json"

CELLD_TEST_SCRIPT_PATH=$example_dir/index.js \
CELLD_TEST_QUEUE_BINDINGS=TASKS=invoice-analysis-v3,BACKLOG=capacity-test,EXPIRING=expiry-test \
CELLD_TEST_QUEUE_CONSUMERS=$queue_consumers \
CELLD_TEST_QUEUE_POLICIES=$queue_policies \
CELLD_QUEUE_TEST_FAILPOINT=consumer_expire:expiry-test:return \
CELLD_NATS_URL=nats://127.0.0.1:$nats_port \
CELLD_NATS_NAMESPACE=celld-demo \
CELLD_NATS_REPLICAS=1 \
CELLD_WORKERS=1 \
RUST_LOG=celld=info \
"$celld_bin" --listen 127.0.0.1:$http_port >"$celld_log" 2>&1 &
celld_pid=$!

attempt=0
while :; do
  root_response=$(curl -fsS "http://127.0.0.1:$http_port/" 2>/dev/null || true)
  case "$root_response" in
    *'"enqueue"'*) break ;;
  esac
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 100 ] || ! kill -0 "$celld_pid" 2>/dev/null; then
    echo "celld did not start" >&2
    sed -n '1,200p' "$celld_log" >&2
    exit 1
  fi
  sleep 0.1
done

queue_cmd() {
  CELLD_NATS_URL=nats://127.0.0.1:$nats_port \
  CELLD_NATS_REPLICAS=1 \
  "$celld_bin" queues "$@" --development
}

echo "Producer response:"
curl -fsS -X POST "http://127.0.0.1:$http_port/enqueue" \
  -H 'content-type: application/json' \
  --data '{"invoice":"INV-42","total":1995}'
echo

attempt=0
while :; do
  processed=$(curl -fsS "http://127.0.0.1:$http_port/processed")
  case "$processed" in
    *'"jobId"'*) break ;;
  esac
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 100 ]; then
    echo "queue message was not delivered" >&2
    sed -n '1,200p' "$celld_log" >&2
    exit 1
  fi
  sleep 0.1
done

echo "Consumer observed:"
echo "$processed"

echo "Batch response:"
curl -fsS -X POST "http://127.0.0.1:$http_port/enqueue-batch" \
  -H 'content-type: application/json' \
  --data '[{"invoice":"INV-BATCH-1"},{"invoice":"INV-BATCH-2"},{"invoice":"INV-BATCH-3"}]'
echo
for invoice in INV-BATCH-1 INV-BATCH-2 INV-BATCH-3; do
  wait_processed_invoice "$invoice" || {
    echo "batch message $invoice was not delivered" >&2
    sed -n '1,200p' "$celld_log" >&2
    exit 1
  }
done
echo "Batch messages delivered: 3"

for attempt in 1 2; do
  if [ "$attempt" -eq 1 ]; then
    idempotent_body='{"idempotencyKey":"invoice-idempotent-v1","input":{"invoice":"INV-IDEMPOTENT"}}'
  else
    idempotent_body='{"idempotencyKey":"invoice-idempotent-v1","input":{"invoice":"INV-IDEMPOTENT-CONFLICT"}}'
  fi
  status=$(curl -sS -o "$demo_dir/idempotent-$attempt.json" -w '%{http_code}' \
    -X POST "http://127.0.0.1:$http_port/enqueue-idempotent" \
    -H 'content-type: application/json' --data "$idempotent_body")
  if [ "$status" -ne 202 ]; then
    echo "idempotent send $attempt returned HTTP $status" >&2
    sed -n '1,120p' "$demo_dir/idempotent-$attempt.json" >&2
    exit 1
  fi
done
wait_processed_invoice INV-IDEMPOTENT || {
  echo "idempotent message was not delivered" >&2
  exit 1
}
sleep 1.2
idempotent_count=$(processed_invoice_count INV-IDEMPOTENT)
idempotent_conflicts=$(processed_invoice_count INV-IDEMPOTENT-CONFLICT)
if [ "$idempotent_count" -ne 1 ] || [ "$idempotent_conflicts" -ne 0 ]; then
  echo "stable idempotency key produced $idempotent_count deliveries" >&2
  exit 1
fi
echo "Stable key kept the first payload after a conflicting second send."

idempotent_batch='[
  {"idempotencyKey":"batch-idempotent-a","input":{"invoice":"INV-IDEMPOTENT-BATCH-A"}},
  {"idempotencyKey":"batch-idempotent-b","input":{"invoice":"INV-IDEMPOTENT-BATCH-B"}}
]'
for attempt in 1 2; do
  status=$(curl -sS -o "$demo_dir/idempotent-batch-$attempt.json" \
    -w '%{http_code}' -X POST \
    "http://127.0.0.1:$http_port/enqueue-idempotent-batch" \
    -H 'content-type: application/json' --data "$idempotent_batch")
  if [ "$status" -ne 202 ]; then
    echo "idempotent batch send $attempt returned HTTP $status" >&2
    sed -n '1,120p' "$demo_dir/idempotent-batch-$attempt.json" >&2
    exit 1
  fi
done
for invoice in INV-IDEMPOTENT-BATCH-A INV-IDEMPOTENT-BATCH-B; do
  wait_processed_invoice "$invoice" || {
    echo "idempotent batch message $invoice was not delivered" >&2
    exit 1
  }
done
sleep 1.2
for invoice in INV-IDEMPOTENT-BATCH-A INV-IDEMPOTENT-BATCH-B; do
  count=$(processed_invoice_count "$invoice")
  if [ "$count" -ne 1 ]; then
    echo "idempotent batch message $invoice produced $count deliveries" >&2
    exit 1
  fi
done
echo "Repeated keyed batch delivered each logical message once."

mixed_status=$(curl -sS -o "$demo_dir/mixed-idempotency.json" -w '%{http_code}' \
  -X POST "http://127.0.0.1:$http_port/enqueue-idempotent-batch" \
  -H 'content-type: application/json' \
  --data '[{"idempotencyKey":"mixed-a","input":{"invoice":"INV-MIXED-A"}},{"input":{"invoice":"INV-MIXED-B"}}]')
if [ "$mixed_status" -ne 400 ] ||
   ! grep -q 'Every Queue batch message needs an idempotencyKey' \
     "$demo_dir/mixed-idempotency.json"; then
  echo "mixed-idempotency batch did not fail validation" >&2
  sed -n '1,120p' "$demo_dir/mixed-idempotency.json" >&2
  exit 1
fi
sleep 1.2
if [ "$(processed_invoice_count INV-MIXED-A)" -ne 0 ] ||
   [ "$(processed_invoice_count INV-MIXED-B)" -ne 0 ]; then
  echo "mixed-idempotency validation persisted a partial batch" >&2
  exit 1
fi
echo "Mixed-idempotency batch rejected without a persisted prefix."

invalid_key_status=$(curl -sS -o "$demo_dir/invalid-idempotency.json" \
  -w '%{http_code}' -X POST \
  "http://127.0.0.1:$http_port/enqueue-idempotent" \
  -H 'content-type: application/json' \
  --data '{"idempotencyKey":"","input":{"invoice":"INV-INVALID-KEY"}}')
if [ "$invalid_key_status" -ne 400 ] ||
   ! grep -q 'Queue idempotencyKey must contain' \
     "$demo_dir/invalid-idempotency.json"; then
  echo "invalid idempotency key did not fail validation" >&2
  sed -n '1,120p' "$demo_dir/invalid-idempotency.json" >&2
  exit 1
fi
sleep 1.2
if [ "$(processed_invoice_count INV-INVALID-KEY)" -ne 0 ]; then
  echo "invalid idempotency key persisted work" >&2
  exit 1
fi
echo "Invalid idempotency key rejected before persistence."

echo "Retry response:"
curl -fsS -X POST "http://127.0.0.1:$http_port/enqueue" \
  -H 'content-type: application/json' \
  --data '{"invoice":"INV-RETRY","failUntilAttempt":1}'
echo

attempt=0
while :; do
  processed=$(curl -fsS "http://127.0.0.1:$http_port/processed")
  case "$processed" in
    *'"attempts":2'*'"failUntilAttempt":1'*) break ;;
  esac
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 100 ]; then
    echo "queue message was not redelivered" >&2
    sed -n '1,200p' "$celld_log" >&2
    exit 1
  fi
  sleep 0.1
done

echo "Retry observed:"
echo "$processed"

echo "Dead-letter response:"
curl -fsS -X POST "http://127.0.0.1:$http_port/enqueue" \
  -H 'content-type: application/json' \
  --data '{"invoice":"INV-DLQ","failUntilAttempt":100}'
echo

attempt=0
while :; do
  dlq_messages=$(curl -fsS \
    "http://127.0.0.1:$nats_monitor_port/jsz?streams=true&config=true" | \
    jq '[.account_details[].stream_detail[]? | select(.name | startswith("CELLD_DLQ_")) | .state.messages] | add // 0')
  if [ "$dlq_messages" -ge 1 ]; then break; fi
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 150 ]; then
    echo "failed message was not persisted to the DLQ" >&2
    sed -n '1,240p' "$celld_log" >&2
    exit 1
  fi
  sleep 0.1
done
echo "DLQ messages persisted: $dlq_messages"

echo "Expiry terminal response:"
curl -fsS -X POST "http://127.0.0.1:$http_port/enqueue-expiring" \
  -H 'content-type: application/json' \
  --data '{"invoice":"INV-EXPIRED"}'
echo
expiry_entries='[]'
for attempt in $(seq 1 100); do
  expiry_entries=$(queue_cmd dlq-list --plan "$demo_dir/plan.json" \
    --queue expiry-test --failure-kind expired 2>/dev/null || echo '[]')
  [ "$(printf '%s' "$expiry_entries" | jq 'length')" -ge 1 ] && break
  sleep 0.1
done
printf '%s' "$expiry_entries" | jq -e '
  length == 1 and
  .[0].envelope.failure_kind == "expired" and
  .[0].envelope.body.input.invoice == "INV-EXPIRED"' >/dev/null || {
  echo "expired queue message did not produce one explicit DLQ terminal record" >&2
  printf '%s\n' "$expiry_entries" >&2
  exit 1
}
[ "$(processed_invoice_count INV-EXPIRED)" -eq 0 ] || {
  echo "expired queue message reached the application handler" >&2
  exit 1
}
echo "Expired message was terminally recorded before source settlement."

backlog_payload='{"capacityProbe":true}'
for attempt in 1 2 3; do
  capacity_status=$(curl -sS -o "$demo_dir/capacity.txt" -w '%{http_code}' \
    -X POST "http://127.0.0.1:$http_port/enqueue-backlog" \
    -H 'content-type: application/json' \
    --data "$backlog_payload")
  if [ "$capacity_status" -ne 202 ]; then
    echo "unexpected producer-only queue response: HTTP $capacity_status" >&2
    sed -n '1,120p' "$demo_dir/capacity.txt" >&2
    exit 1
  fi
done
capacity_warning=false
for attempt in $(seq 1 100); do
  queue_status=$(curl -fsS "http://127.0.0.1:$http_port/__celld/queues/status")
  capacity_warning=$(printf '%s' "$queue_status" | jq -r '
    .capacity["capacity-test"].primary.pressure == "warning"')
  [ "$capacity_warning" = true ] && break
  sleep 0.1
done
[ "$capacity_warning" = true ] || {
  echo "capacity telemetry did not alert at the 70 percent soft threshold" >&2
  printf '%s\n' "$queue_status" >&2
  exit 1
}
capacity_status=$(curl -sS -o "$demo_dir/capacity-fourth.txt" -w '%{http_code}' \
  -X POST "http://127.0.0.1:$http_port/enqueue-backlog" \
  -H 'content-type: application/json' --data "$backlog_payload")
[ "$capacity_status" -eq 202 ] || {
  echo "capacity queue rejected the message at, rather than above, its hard limit" >&2
  exit 1
}
capacity_status=$(curl -sS -o "$demo_dir/capacity.txt" -w '%{http_code}' \
  -X POST "http://127.0.0.1:$http_port/enqueue-backlog" \
  -H 'content-type: application/json' --data "$backlog_payload")
if [ "$capacity_status" -ne 503 ] || \
   ! grep -q '"code":"QUEUE_FULL"' "$demo_dir/capacity.txt"; then
  echo "bounded queue did not reject new work with QUEUE_FULL" >&2
  sed -n '1,120p' "$demo_dir/capacity.txt" >&2
  exit 1
fi
echo "Capacity response:"
cat "$demo_dir/capacity.txt"
echo

ready_status=$(curl -sS -o /dev/null -w '%{http_code}' \
  "http://127.0.0.1:$http_port/__celld/ready")
if [ "$ready_status" -ne 200 ]; then
  echo "one full queue incorrectly failed runtime readiness" >&2
  exit 1
fi
curl -fsS -X POST "http://127.0.0.1:$http_port/enqueue" \
  -H 'content-type: application/json' \
  --data '{"invoice":"INV-AFTER-BACKLOG-FULL"}' >/dev/null
wait_processed_invoice INV-AFTER-BACKLOG-FULL || {
  echo "full producer-only queue blocked the independent TASKS queue" >&2
  exit 1
}
echo "Independent queue remained ready and processed work after BACKLOG filled."

metrics=$(curl -fsS "http://127.0.0.1:$http_port/__celld/metrics")
for metric in \
  celld_queue_publish_requests_total \
  celld_queue_publish_messages_total \
  celld_queue_publish_ack_duration_seconds \
  celld_queue_publish_end_to_end_duration_seconds \
  celld_queue_consumer_batches_total \
  celld_queue_consumer_handler_duration_seconds \
  celld_queue_consumer_ack_total \
  celld_queue_capacity_ratio \
  celld_queue_capacity_headroom_ratio \
  celld_queue_capacity_pressure \
  celld_queue_terminal_records_total \
  celld_queue_dependency_failures_total \
  celld_queue_lifecycle_state \
  celld_queue_last_activity_seconds \
  celld_queue_idle_stable_observations \
  celld_queue_idle_prediction \
  celld_queue_idle_veto_total
do
  printf '%s\n' "$metrics" | grep -q "^# TYPE $metric" || {
    echo "queue metrics omitted $metric" >&2
    exit 1
  }
done
printf '%s\n' "$metrics" | grep -q \
  'celld_queue_publish_requests_total{queue="invoice-analysis-v3",outcome="accepted"}' || {
  echo "queue metrics omitted accepted publishes" >&2
  exit 1
}
printf '%s\n' "$metrics" | grep -q \
  'celld_queue_consumer_ack_total{queue="invoice-analysis-v3",kind="ack",outcome="accepted"}' || {
  echo "queue metrics omitted successful consumer ACKs" >&2
  exit 1
}
printf '%s\n' "$metrics" | grep -F \
  'celld_queue_publish_messages_total{queue="capacity-test",outcome="full"} 1' >/dev/null || {
  echo "queue metrics did not distinguish the hard capacity rejection" >&2
  exit 1
}
printf '%s\n' "$metrics" | grep -F \
  'celld_queue_capacity_pressure{backend="nats",queue="capacity-test",stream="primary",level="exhausted"} 1' >/dev/null || {
  echo "queue metrics did not expose exhausted recovery headroom" >&2
  exit 1
}
for outcome in persisted source_settled; do
  printf '%s\n' "$metrics" | grep -F \
    "celld_queue_terminal_records_total{queue=\"expiry-test\",reason=\"expiry\",outcome=\"$outcome\"} 1" >/dev/null || {
    echo "queue metrics omitted expiry terminal outcome $outcome" >&2
    exit 1
  }
done
printf '%s\n' "$metrics" | grep -F \
  'celld_queue_terminal_records_total{queue="invoice-analysis-v3",reason="dlq",outcome="persisted"} 1' >/dev/null || {
  echo "queue metrics did not distinguish DLQ terminal persistence" >&2
  exit 1
}
queue_status=$(curl -fsS "http://127.0.0.1:$http_port/__celld/queues/status")
printf '%s' "$queue_status" | jq -e \
  '.live and .ready and .nats_connected and (.fatal == null)' >/dev/null || {
  echo "queue runtime was not healthy after the edge cases" >&2
  printf '%s\n' "$queue_status" >&2
  exit 1
}
printf '%s' "$queue_status" | jq -e '
  .lifecycle["invoice-analysis-v3"] as $work |
  .lifecycle["capacity-test"] as $producer_only |
  .capacity["capacity-test"].primary as $capacity |
  ($work.record_status == "valid") and
  ($work.state == "active") and
  ($work.generation >= 1) and
  ($work.observation.would_quiesce == false) and
  ($work.observation.vetoes | index("recent_activity") != null) and
  ($producer_only.record_status == "valid") and
  ($producer_only.observation.would_quiesce == false) and
  ($producer_only.observation.vetoes | index("no_consumer") != null) and
  ($capacity.messages == 4) and
  ($capacity.max_messages == 4) and
  ($capacity.message_headroom == 0) and
  ($capacity.pressure == "exhausted") and
  (.terminal_records["expiry-test:expiry:persisted"] == 1) and
  (.terminal_records["expiry-test:expiry:source_settled"] == 1)' >/dev/null || {
  echo "observe-only lifecycle status did not explain both queue decisions" >&2
  printf '%s\n' "$queue_status" >&2
  exit 1
}
printf '%s\n' "$metrics" | grep -q \
  'celld_queue_lifecycle_state{backend="nats",queue="invoice-analysis-v3",state="active"} 1' || {
  echo "queue metrics omitted the active lifecycle state" >&2
  exit 1
}
printf '%s\n' "$metrics" | grep -q \
  'celld_queue_idle_veto_total{backend="nats",queue="capacity-test",reason="no_consumer"}' || {
  echo "queue metrics omitted the producer-only lifecycle veto" >&2
  exit 1
}
echo "Final queue runtime state:"
printf '%s' "$queue_status" | jq -c \
  '{live,ready,nats_connected,components:[.components[] | {component,state,in_flight}],capacity,terminal_records,lifecycle}'
echo "End-to-end NATS queue binding succeeded."
