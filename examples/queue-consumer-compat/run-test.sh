#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
backend=${QUEUE_COMPAT_BACKEND:-embedded}
http_port=${QUEUE_COMPAT_PORT:-19288}
nats_port=${QUEUE_COMPAT_NATS_PORT:-14722}
test_dir=$(mktemp -d)
celld_pid=
nats_pid=

cleanup() {
  [ -z "$celld_pid" ] || kill "$celld_pid" 2>/dev/null || true
  [ -z "$celld_pid" ] || wait "$celld_pid" 2>/dev/null || true
  [ -z "$nats_pid" ] || kill "$nats_pid" 2>/dev/null || true
  [ -z "$nats_pid" ] || wait "$nats_pid" 2>/dev/null || true
  rm -rf -- "$test_dir"
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  sed -n '1,320p' "$test_dir/celld.log" >&2 2>/dev/null || true
  exit 1
}

wait_ready() {
  for attempt in $(seq 1 400); do
    curl -fsS "http://127.0.0.1:$http_port/__celld/ready" >/dev/null 2>&1 && return 0
    kill -0 "$celld_pid" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

CELLD_TEST_SCRIPT_PATH=$example_dir/queue-only.js \
CELLD_WORKERS=1 \
"$celld_bin" --listen "127.0.0.1:$http_port" >"$test_dir/queue-only.log" 2>&1 &
celld_pid=$!
wait_ready || fail "queue-only Worker did not load"
kill "$celld_pid"
wait "$celld_pid" || fail "queue-only Worker did not stop cleanly"
celld_pid=

CELLD_TEST_SCRIPT_PATH=$example_dir/fetch-only.js \
CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"missing-handler","max_batch_size":1,"max_batch_timeout":0,"max_retries":1}]' \
CELLD_TEST_QUEUE_POLICIES='[{"queue":"missing-handler","max_bytes":1048576,"max_messages":10}]' \
CELLD_QUEUE_BACKEND=$backend \
CELLD_QUEUE_NAMESPACE=missing-handler-$backend \
CELLD_TEST_DATA_DIR=$test_dir/missing-handler-data \
CELLD_OUTPUT_GATE=0 \
"$celld_bin" --listen "127.0.0.1:$http_port" >"$test_dir/missing-handler.log" 2>&1 &
celld_pid=$!
for attempt in $(seq 1 200); do
  kill -0 "$celld_pid" 2>/dev/null || break
  sleep 0.025
done
if kill -0 "$celld_pid" 2>/dev/null; then
  fail "consumer without a queue handler did not fail startup"
fi
if wait "$celld_pid"; then
  fail "consumer without a queue handler exited successfully"
fi
celld_pid=
grep -q 'no callable default-export queue handler' "$test_dir/missing-handler.log" ||
  fail "missing queue handler startup error was unclear"

case "$backend" in
  nats)
    command -v nats-server >/dev/null 2>&1 || fail "nats-server is required"
    nats-server -js -a 127.0.0.1 -p "$nats_port" \
      -sd "$test_dir/jetstream" >"$test_dir/nats.log" 2>&1 &
    nats_pid=$!
    for attempt in $(seq 1 200); do
      grep -q "Server is ready" "$test_dir/nats.log" 2>/dev/null && break
      kill -0 "$nats_pid" 2>/dev/null || fail "NATS stopped during startup"
      sleep 0.05
    done
    nats_env="CELLD_NATS_URL=nats://127.0.0.1:$nats_port"
    ;;
  embedded) nats_env= ;;
  *) fail "QUEUE_COMPAT_BACKEND must be nats or embedded" ;;
esac

env $nats_env \
CELLD_TEST_SCRIPT_PATH=$example_dir/index.js \
CELLD_TEST_QUEUE_BINDINGS=TASKS=consumer-compat \
CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"consumer-compat","max_batch_size":10,"max_batch_timeout":1,"max_retries":3}]' \
CELLD_TEST_QUEUE_POLICIES='[{"queue":"consumer-compat","max_bytes":10485760,"max_messages":10000}]' \
CELLD_QUEUE_BACKEND=$backend \
CELLD_QUEUE_NAMESPACE=consumer-compat-$backend \
CELLD_NATS_REPLICAS=1 \
CELLD_TEST_DATA_DIR=$test_dir/data \
CELLD_OUTPUT_GATE=0 \
CELLD_WORKERS=1 \
RUST_LOG=celld=warn \
"$celld_bin" --listen "127.0.0.1:$http_port" >"$test_dir/celld.log" 2>&1 &
celld_pid=$!
wait_ready || fail "$backend compatibility Worker did not start"

post() {
  curl -fsS -X POST "http://127.0.0.1:$http_port$1" \
    -H 'content-type: application/json' --data "$2" >/dev/null
}

wait_for() {
  expression=$1
  for attempt in $(seq 1 500); do
    state=$(curl -fsS "http://127.0.0.1:$http_port/status" 2>/dev/null || echo '{}')
    printf '%s' "$state" | jq -e "$expression" >/dev/null 2>&1 && return 0
    sleep 0.05
  done
  return 1
}

post /send '{"key":"shape","mode":"normal"}'
wait_for '.shape.attempts == [1] and .shape.shapes[0].timestampIsDate and
  .shape.shapes[0].batchFrozen and .shape.shapes[0].messagesFrozen and
  .shape.shapes[0].messageFrozen' || fail "native MessageBatch shape was wrong"

post /send '{"key":"invalid-delay","mode":"invalid-delay"}'
wait_for '."invalid-delay".attempts == [1] and
  ."invalid-delay".validationError == "RangeError"' ||
  fail "retry delay did not throw synchronously"

post /send '{"key":"ack-throw","mode":"explicit-ack-then-throw"}'
wait_for '."ack-throw".attempts == [1]' || fail "explicit ACK was not observed"
sleep 1
wait_for '."ack-throw".attempts == [1]' || fail "explicit ACK was lost after throw"

post /send '{"key":"retry-throw","mode":"explicit-retry-then-throw"}'
wait_for '."retry-throw".attempts == [1,2]' ||
  fail "explicit retry did not survive handler failure"

post /send '{"key":"sync-throw","mode":"sync-throw"}'
wait_for '."sync-throw".attempts == [1,2]' ||
  fail "synchronous handler throw did not retry an untouched message"

post /send '{"key":"wait-reject","mode":"wait-until-rejection"}'
wait_for '."wait-reject".attempts == [1,2]' ||
  fail "waitUntil rejection did not retry an untouched message"

post /send '{"key":"ack-wait-reject","mode":"ack-before-wait-until-rejection"}'
wait_for '."ack-wait-reject".attempts == [1]' || fail "ACK/waitUntil case was not observed"
sleep 1
wait_for '."ack-wait-reject".attempts == [1]' ||
  fail "explicit ACK was lost after waitUntil rejection"

post /send '{"key":"precedence","mode":"precedence"}'
wait_for '.precedence.attempts == [1,2]' || fail "disposition precedence was wrong"

post /send '{"key":"delayed","mode":"delayed-retry"}'
wait_for '.delayed.attempts == [1,2]' || fail "delayed retry was not redelivered"
wait_for '(.delayed.observedAt[1] - .delayed.observedAt[0]) >= 900' ||
  fail "per-message retry delay was not honored"

post /send-batch '[
  {"key":"mixed-ack","mode":"mixed-ack"},
  {"key":"mixed-retry","mode":"mixed-retry"},
  {"key":"mixed-throw","mode":"mixed-throw"}
]'
wait_for '."mixed-ack".attempts == [1] and
  ."mixed-retry".attempts == [1,2] and ."mixed-throw".attempts == [1,2]' ||
  fail "mixed per-message settlement was wrong"

if [ "$backend" = nats ]; then
  curl -fsS "http://127.0.0.1:$http_port/__celld/metrics" |
    grep -q 'celld_queue_consumer_ack_confirmation_duration_seconds_count' ||
    fail "confirmed ACK latency metric was absent"
fi

echo "$backend native queue consumer compatibility tests succeeded."
