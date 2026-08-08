#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
nats_bin=${NATS_SERVER_BIN:-nats-server}
http_port=${CELLD_LLM_QUEUE_PORT:-19687}
nats_port=${CELLD_LLM_QUEUE_NATS_PORT:-14922}
sink_port=19688
sink_token=local-demo-only
output_file=${JSONL_OUTPUT_FILE:-/home/exedev/llm-queue-output/work.jsonl}
demo_dir=$(mktemp -d)
sink_pid=
nats_pid=
celld_pid=

cleanup() {
  [ -z "$celld_pid" ] || kill "$celld_pid" 2>/dev/null || true
  [ -z "$celld_pid" ] || wait "$celld_pid" 2>/dev/null || true
  [ -z "$nats_pid" ] || kill "$nats_pid" 2>/dev/null || true
  [ -z "$nats_pid" ] || wait "$nats_pid" 2>/dev/null || true
  [ -z "$sink_pid" ] || kill "$sink_pid" 2>/dev/null || true
  [ -z "$sink_pid" ] || wait "$sink_pid" 2>/dev/null || true
  rm -rf -- "$demo_dir"
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  for log in "$demo_dir"/*.log; do
    [ -f "$log" ] && sed -n '1,240p' "$log" >&2 || true
  done
  exit 1
}

[ -x "$celld_bin" ] || fail "build celld first: cargo build -p celld"
command -v "$nats_bin" >/dev/null 2>&1 || fail "nats-server is required"
command -v curl >/dev/null 2>&1 || fail "curl is required"
command -v jq >/dev/null 2>&1 || fail "jq is required"
command -v python3 >/dev/null 2>&1 || fail "python3 is required"

curl -fsS https://llm.int.exe.xyz/v1/models | jq -e \
  '.data | any(.id == "gpt-5.6-luna")' >/dev/null ||
  fail "the attached exe.dev LLM integration does not expose gpt-5.6-luna"

python3 "$example_dir/jsonl-sink.py" --port "$sink_port" \
  --output "$output_file" --token "$sink_token" >"$demo_dir/sink.log" 2>&1 &
sink_pid=$!
for attempt in $(seq 1 200); do
  curl -fsS "http://127.0.0.1:$sink_port/health" >/dev/null 2>&1 && break
  kill -0 "$sink_pid" 2>/dev/null || fail "JSONL sink stopped during startup"
  sleep 0.05
done
curl -fsS "http://127.0.0.1:$sink_port/health" >/dev/null ||
  fail "JSONL sink did not become ready"

"$nats_bin" -js -a 127.0.0.1 -p "$nats_port" \
  -sd "$demo_dir/jetstream" >"$demo_dir/nats.log" 2>&1 &
nats_pid=$!
for attempt in $(seq 1 200); do
  grep -q "Server is ready" "$demo_dir/nats.log" 2>/dev/null && break
  kill -0 "$nats_pid" 2>/dev/null || fail "NATS stopped during startup"
  sleep 0.05
done
grep -q "Server is ready" "$demo_dir/nats.log" || fail "NATS did not become ready"

CELLD_TEST_SCRIPT_PATH=$example_dir/index.js \
CELLD_TEST_QUEUE_BINDINGS=SUMMARIZED_WORK=llm-summaries \
CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"llm-summaries","max_batch_size":10,"max_batch_timeout":1,"max_retries":5}]' \
CELLD_TEST_QUEUE_POLICIES='[{"queue":"llm-summaries","max_bytes":67108864,"max_messages":10000,"max_age_seconds":604800}]' \
CELLD_NATS_URLS="nats://127.0.0.1:$nats_port" \
CELLD_NATS_NAMESPACE=llm-queue-jsonl-demo \
CELLD_NATS_REPLICAS=1 \
CELLD_NATS_ALLOW_INSECURE=on \
CELLD_WORKERS=1 \
RUST_LOG=celld=warn \
"$celld_bin" --listen "127.0.0.1:$http_port" >"$demo_dir/celld.log" 2>&1 &
celld_pid=$!
for attempt in $(seq 1 400); do
  curl -fsS "http://127.0.0.1:$http_port/__celld/ready" >/dev/null 2>&1 && break
  kill -0 "$celld_pid" 2>/dev/null || fail "celld stopped during startup"
  sleep 0.05
done
curl -fsS "http://127.0.0.1:$http_port/__celld/ready" >/dev/null ||
  fail "celld did not become ready"

assert_work_error() {
  test_name=$1
  expected_status=$2
  test_payload=$3
  error_file="$demo_dir/$test_name.json"
  actual_status=$(curl -sS -o "$error_file" -w '%{http_code}' \
    -X POST "http://127.0.0.1:$http_port/work" \
    -H 'content-type: application/json' --data-binary "$test_payload") ||
    fail "$test_name request failed at the HTTP transport"
  [ "$actual_status" = "$expected_status" ] ||
    fail "$test_name returned HTTP $actual_status, expected $expected_status"
  jq -e '.error | type == "string" and length > 0' "$error_file" >/dev/null ||
    fail "$test_name did not return a structured JSON error"
}

assert_work_error invalid-json 400 '{'
assert_work_error array-input 400 '[]'
assert_work_error null-input 400 'null'

oversized_file="$demo_dir/oversized.json"
oversized_status=$(python3 -c \
  'import json, sys; json.dump({"blob": "x" * (128 * 1024)}, sys.stdout, separators=(",", ":"))' |
  curl -sS -o "$oversized_file" -w '%{http_code}' \
    -X POST "http://127.0.0.1:$http_port/work" \
    -H 'content-type: application/json' --data-binary @-) ||
  fail "oversized request failed at the HTTP transport"
[ "$oversized_status" = 413 ] ||
  fail "oversized request returned HTTP $oversized_status, expected 413"
jq -e '.error | contains("exceeds")' "$oversized_file" >/dev/null ||
  fail "oversized request did not return the expected structured error"

payload='{"account":"Acme Manufacturing","region":"us-east","orders":3,"revenue":48250,"status":"healthy","risks":["supplier delay"]}'
response_file="$demo_dir/work-response.json"
response_status=$(curl -sS -o "$response_file" -w '%{http_code}' \
  -X POST "http://127.0.0.1:$http_port/work" \
  -H 'content-type: application/json' --data-binary "$payload") ||
  fail "POST /work failed at the HTTP transport"
[ "$response_status" = 202 ] ||
  fail "POST /work returned HTTP $response_status, expected 202"
response=$(sed -n '1p' "$response_file")
work_id=$(printf '%s' "$response" | jq -er '.workId') ||
  fail "POST /work response had no workId"
printf '%s' "$response" | jq -e \
  '.accepted == true and (.summary | type == "string" and length > 0)' \
  >/dev/null || fail "POST /work response was not an accepted summarized job"
printf 'POST /work response:\n%s\n' "$(printf '%s' "$response" | jq .)"

found=false
for attempt in $(seq 1 600); do
  if [ -f "$output_file" ] && jq -se --arg workId "$work_id" \
      'any(.[]; .workId == $workId)' "$output_file" >/dev/null 2>&1; then
    found=true
    break
  fi
  sleep 0.05
done
[ "$found" = true ] || fail "queued record did not reach $output_file"

record=$(jq -sc --arg workId "$work_id" \
  '.[] | select(.workId == $workId)' "$output_file")
printf '%s' "$record" | jq -e --argjson input "$payload" \
  '.input == $input and
   (.summary | type == "string" and length > 0) and
   .delivery.queue == "llm-summaries" and
   .delivery.attempts == 1 and
   (.delivery.messageId | type == "string" and length > 0)' >/dev/null ||
  fail "the JSONL record did not preserve input and first-delivery metadata"

matching_lines=$(jq -sc --arg workId "$work_id" \
  '[.[] | select(.workId == $workId)] | length' "$output_file")
[ "$matching_lines" = 1 ] ||
  fail "expected one JSONL line for $work_id, found $matching_lines"
duplicate_response=$(curl -fsS -X POST "http://127.0.0.1:$sink_port/append" \
  -H "authorization: Bearer $sink_token" \
  -H 'content-type: application/json' --data-binary "$record") ||
  fail "direct duplicate-delivery check failed"
printf '%s' "$duplicate_response" | jq -e \
  '.ok == true and .appended == false and .duplicate == true' >/dev/null ||
  fail "the JSONL sink did not identify a duplicate workId"
matching_lines=$(jq -sc --arg workId "$work_id" \
  '[.[] | select(.workId == $workId)] | length' "$output_file")
[ "$matching_lines" = 1 ] ||
  fail "duplicate delivery appended another JSONL line for $work_id"

metrics=$(curl -fsS "http://127.0.0.1:$http_port/__celld/metrics") ||
  fail "could not read celld metrics"
printf '%s\n' "$metrics" | grep -q \
  'celld_queue_consumer_ack_total{queue="llm-summaries",kind="ack",outcome="accepted"} 1' ||
  fail "celld metrics did not confirm the queue ACK"

printf 'Appended JSONL record:\n%s\n' "$(printf '%s' "$record" | jq .)"
printf 'Confirmed ACK metric and idempotent duplicate handling.\n'
printf 'Rejected invalid, non-object, and oversized request bodies.\n'
printf 'JSONL output: %s\n' "$output_file"
printf 'LLM-to-queue-to-JSONL demo succeeded.\n'
