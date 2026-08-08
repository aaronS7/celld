#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
nats_bin=${NATS_SERVER_BIN:-nats-server}
test_dir=$(mktemp -d)
nats_port=${CELLD_SUPERVISION_NATS_PORT:-14522}
http_port=${CELLD_SUPERVISION_PORT:-18987}
nats_pid=
celld_pid=

cleanup() {
  if [ -n "$celld_pid" ]; then kill "$celld_pid" 2>/dev/null || true; fi
  if [ -n "$celld_pid" ]; then wait "$celld_pid" 2>/dev/null || true; fi
  if [ -n "$nats_pid" ]; then kill "$nats_pid" 2>/dev/null || true; fi
  if [ -n "$nats_pid" ]; then wait "$nats_pid" 2>/dev/null || true; fi
  rm -rf -- "$test_dir"
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  sed -n '1,240p' "$test_dir/celld.log" >&2 2>/dev/null || true
  exit 1
}

wait_http() {
  path=$1
  expected=$2
  for attempt in $(seq 1 300); do
    status=$(curl -sS -o /dev/null -w '%{http_code}' \
      "http://127.0.0.1:$http_port$path" 2>/dev/null || true)
    if [ "$status" = "$expected" ]; then return 0; fi
    if [ -n "$celld_pid" ] && ! kill -0 "$celld_pid" 2>/dev/null; then return 1; fi
    sleep 0.05
  done
  return 1
}

start_celld() {
  failpoint=$1
  : >"$test_dir/celld.log"
  CELLD_TEST_SCRIPT_PATH=$example_dir/benchmark.js \
  CELLD_TEST_QUEUE_BINDINGS=BENCH_ACKS=supervision \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"supervision","max_batch_size":10,"max_batch_timeout":1,"max_retries":2}]' \
  CELLD_TEST_QUEUE_POLICIES='[{"queue":"supervision","max_bytes":10485760,"max_messages":10000}]' \
  CELLD_NATS_URLS="nats://127.0.0.1:$nats_port" \
  CELLD_NATS_NAMESPACE=celld-supervision \
  CELLD_NATS_REPLICAS=1 \
  CELLD_NATS_ALLOW_INSECURE=on \
  CELLD_QUEUE_TEST_FAILPOINT="$failpoint" \
  RUST_LOG=celld=warn \
  "$celld_bin" --listen "127.0.0.1:$http_port" >"$test_dir/celld.log" 2>&1 &
  celld_pid=$!
}

stop_celld() {
  if [ -n "$celld_pid" ]; then kill "$celld_pid" 2>/dev/null || true; fi
  if [ -n "$celld_pid" ]; then wait "$celld_pid" 2>/dev/null || true; fi
  celld_pid=
}

if [ ! -x "$celld_bin" ]; then fail "build celld first"; fi
if ! command -v "$nats_bin" >/dev/null 2>&1; then fail "nats-server is required"; fi

"$nats_bin" -js -a 127.0.0.1 -p "$nats_port" \
  -sd "$test_dir/jetstream" >"$test_dir/nats.log" 2>&1 &
nats_pid=$!
for attempt in $(seq 1 200); do
  grep -q "Server is ready" "$test_dir/nats.log" 2>/dev/null && break
  sleep 0.05
done
grep -q "Server is ready" "$test_dir/nats.log" || fail "NATS did not start"

start_celld ignored:return
wait_http /__celld/ready 200 || fail "healthy queue runtime did not become ready"
wait_http /__celld/live 200 || fail "healthy queue runtime did not become live"
queue_status=$(curl -fsS "http://127.0.0.1:$http_port/__celld/queues/status")
printf '%s' "$queue_status" |
  jq -e '.ready and .live and (.components | length >= 4)' >/dev/null || {
  printf '%s\n' "$queue_status" >&2
  fail "detailed queue status was incomplete"
}
curl -fsS "http://127.0.0.1:$http_port/__celld/metrics" |
  grep -q '^celld_queue_component_up' || fail "queue metrics were not exposed"
stop_celld

for component in publisher consumer connectivity lifecycle; do
  for action in return panic; do
    start_celld "$component:$action"
    for attempt in $(seq 1 200); do
      if ! kill -0 "$celld_pid" 2>/dev/null; then break; fi
      sleep 0.05
    done
    if kill -0 "$celld_pid" 2>/dev/null; then fail "$component $action did not stop celld"; fi
    if wait "$celld_pid"; then fail "$component $action exited with status zero"; fi
    grep -q 'queue_component_fatal' "$test_dir/celld.log" ||
      fail "$component $action did not emit a fatal event"
    celld_pid=
  done
done

start_celld publisher:freeze
wait_http /__celld/ready 200 || fail "frozen publisher was not initially observable"
curl -sS -o "$test_dir/frozen-publish.json" -w '%{http_code}' \
  -X POST "http://127.0.0.1:$http_port/benchmark/publish" \
  -H 'content-type: application/json' \
  --data '{"target":"acks","runId":"frozen","count":1,"batchSize":1,"concurrency":1}' \
  >"$test_dir/frozen-publish-status" 2>/dev/null &
publish_pid=$!
wait_http /__celld/ready 503 || fail "frozen publisher did not fail readiness"
for attempt in $(seq 1 200); do
  if ! kill -0 "$celld_pid" 2>/dev/null; then break; fi
  sleep 0.05
done
if kill -0 "$celld_pid" 2>/dev/null; then fail "frozen publisher did not stop celld"; fi
if wait "$celld_pid"; then fail "frozen publisher exited with status zero"; fi
grep -q 'component control loop stalled' "$test_dir/celld.log" ||
  fail "frozen publisher was not classified as stalled"
celld_pid=
for attempt in $(seq 1 100); do
  kill -0 "$publish_pid" 2>/dev/null || break
  sleep 0.05
done
if kill -0 "$publish_pid" 2>/dev/null; then
  kill "$publish_pid" 2>/dev/null || true
  fail "pending publish did not reject after publisher termination"
fi
wait "$publish_pid" 2>/dev/null || true
[ "$(cat "$test_dir/frozen-publish-status")" != 200 ] ||
  fail "frozen publisher request unexpectedly succeeded"

for component in consumer connectivity lifecycle; do
  start_celld "$component:freeze"
  wait_http /__celld/ready 200 || fail "frozen $component was not initially observable"
  wait_http /__celld/ready 503 || fail "frozen $component did not fail readiness"
  for attempt in $(seq 1 250); do
    if ! kill -0 "$celld_pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if kill -0 "$celld_pid" 2>/dev/null; then fail "frozen $component did not stop celld"; fi
  if wait "$celld_pid"; then fail "frozen $component exited with status zero"; fi
  grep -q 'component control loop stalled' "$test_dir/celld.log" ||
    fail "frozen $component was not classified as stalled"
  celld_pid=
done

start_celld ignored:return
wait_http /__celld/ready 200 || fail "clean service-manager restart did not become ready"
stop_celld

echo "Queue task supervision tests succeeded."
