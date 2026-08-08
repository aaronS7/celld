#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/release/celld}
minio_bin=${MINIO_BIN:-minio}
mc_bin=${MC_BIN:-mc}
http_port=${CELLD_EMBEDDED_BENCH_PORT:-19388}
minio_port=${CELLD_EMBEDDED_BENCH_MINIO_PORT:-19400}
minio_console_port=${CELLD_EMBEDDED_BENCH_MINIO_CONSOLE_PORT:-19401}
shards=${BENCH_SHARDS:-1}
embedded_workers=${BENCH_EMBEDDED_WORKERS:-$shards}
app_workers=${BENCH_APP_WORKERS:-1}
sequential_messages=${BENCH_SEQUENTIAL_MESSAGES:-100}
concurrent_messages=${BENCH_CONCURRENT_MESSAGES:-500}
batch_messages=${BENCH_BATCH_MESSAGES:-1000}
work_messages=${BENCH_WORK_MESSAGES:-1000}
payload_bytes=${BENCH_PAYLOAD_BYTES:-256}
ack_probe_messages=${BENCH_ACK_PROBE_MESSAGES:-100}
idle_seconds=${BENCH_IDLE_SECONDS:-10}
bench_dir=$(mktemp -d)
data_dir=$bench_dir/celld-data
mc_config=$bench_dir/mc
trace_file=$bench_dir/minio-trace.jsonl
celld_log=$bench_dir/celld.log
minio_pid=
trace_pid=
celld_pid=

cleanup() {
  [ -z "$celld_pid" ] || kill "$celld_pid" 2>/dev/null || true
  [ -z "$trace_pid" ] || kill "$trace_pid" 2>/dev/null || true
  [ -z "$minio_pid" ] || kill "$minio_pid" 2>/dev/null || true
  [ -z "$celld_pid" ] || wait "$celld_pid" 2>/dev/null || true
  [ -z "$trace_pid" ] || wait "$trace_pid" 2>/dev/null || true
  [ -z "$minio_pid" ] || wait "$minio_pid" 2>/dev/null || true
  if [ "${CELLD_KEEP_BENCH_DIR:-0}" = 1 ]; then
    echo "Preserved embedded benchmark directory: $bench_dir" >&2
  else
    rm -rf -- "$bench_dir"
  fi
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  sed -n '1,240p' "$celld_log" >&2 2>/dev/null || true
  sed -n '1,160p' "$bench_dir/minio.log" >&2 2>/dev/null || true
  exit 1
}

now_ns() {
  date +%s%N
}

elapsed_ms() {
  echo $((($2 - $1) / 1000000))
}

trace_lines() {
  wc -l <"$trace_file" | tr -d ' '
}

trace_summary() {
  start=$1
  end=$2
  first=$((start + 1))
  if [ "$end" -lt "$first" ]; then
    printf '%s\n' '{"requests":0,"requestBytes":0,"responseBytes":0,"byApi":{}}'
    return
  fi
  sed -n "${first},${end}p" "$trace_file" | jq -s '
    map(select(.type == "S3")) |
    {
      requests: length,
      requestBytes: ([.[].callStats.rx // 0] | add // 0),
      responseBytes: ([.[].callStats.tx // 0] | add // 0),
      putObjectRequests: ([.[] | select(.api == "s3.PutObject")] | length),
      putObjectRequestBytes: ([.[] | select(.api == "s3.PutObject") |
        .callStats.rx // 0] | add // 0),
      byApi: (sort_by(.api) | group_by(.api) |
        map({key: .[0].api, value: length}) | from_entries)
    }'
}

cpu_ticks() {
  awk '{print $14 + $15}' "/proc/$1/stat"
}

start_celld() {
  : >"$celld_log"
  AWS_ACCESS_KEY_ID=embeddedbench \
  AWS_SECRET_ACCESS_KEY=embedded-benchmark-secret \
  AWS_REGION=us-east-1 \
  S3_ENDPOINT="http://127.0.0.1:$minio_port" \
  CELLD_TEST_BUCKET=celld-embedded-benchmark \
  CELLD_TEST_DATA_DIR=$data_dir \
  CELLD_TEST_SCRIPT_PATH=$repo_dir/examples/nats-queue/benchmark.js \
  CELLD_TEST_QUEUE_BINDINGS=BENCH_ACKS=benchmark-acks,BENCH_WORK=benchmark-work \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"benchmark-work","max_batch_size":100,"max_batch_timeout":1,"max_retries":3}]' \
  CELLD_TEST_QUEUE_POLICIES='[{"queue":"benchmark-acks","max_bytes":536870912,"max_messages":1000000},{"queue":"benchmark-work","max_bytes":536870912,"max_messages":1000000}]' \
  CELLD_QUEUE_BACKEND=embedded \
  CELLD_QUEUE_NAMESPACE=celld-embedded-benchmark \
  CELLD_EMBEDDED_SHARDS=$shards \
  CELLD_EMBEDDED_WORKERS=$embedded_workers \
  CELLD_NODE=embedded-benchmark-node \
  CELLD_OUTPUT_GATE=1 \
  CELLD_WORKERS=$app_workers \
  CELLD_NATS_SHUTDOWN_GRACE_S=5 \
  RUST_LOG=${RUST_LOG:-celld=warn} \
  "$celld_bin" --listen "127.0.0.1:$http_port" >"$celld_log" 2>&1 &
  celld_pid=$!
}

wait_celld() {
  for attempt in $(seq 1 600); do
    root=$(curl -fsS "http://127.0.0.1:$http_port/" 2>/dev/null || true)
    ready=$(curl -sS -o /dev/null -w '%{http_code}' \
      "http://127.0.0.1:$http_port/__celld/ready" 2>/dev/null || true)
    case "$root:$ready" in
      *'"benchmark"'*:200) return 0 ;;
    esac
    kill -0 "$celld_pid" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

wait_embedded_snapshot() {
  for attempt in $(seq 1 300); do
    queue_status=$(curl -sS \
      "http://127.0.0.1:$http_port/__celld/queues/status" 2>/dev/null || true)
    if printf '%s' "$queue_status" | jq -e '.embedded.ok == true' >/dev/null 2>&1; then
      printf '%s' "$queue_status"
      return 0
    fi
    kill -0 "$celld_pid" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

post_benchmark() {
  target=$1
  count=$2
  batch_size=$3
  concurrency=$4
  run_id=$5
  body=$(jq -nc \
    --arg target "$target" --arg runId "$run_id" \
    --argjson count "$count" --argjson batchSize "$batch_size" \
    --argjson concurrency "$concurrency" --argjson payloadBytes "$payload_bytes" \
    '{target:$target,runId:$runId,count:$count,batchSize:$batchSize,
      concurrency:$concurrency,payloadBytes:$payloadBytes}')
  started=$(now_ns)
  response_file=$bench_dir/benchmark-$run_id.json
  response_status=$(curl -sS -o "$response_file" -w '%{http_code}' -X POST \
    "http://127.0.0.1:$http_port/benchmark/publish" \
    -H 'content-type: application/json' --data "$body")
  case "$response_status" in
    2??) ;;
    *) fail "benchmark $run_id returned HTTP $response_status: $(cat "$response_file")" ;;
  esac
  response=$(cat "$response_file")
  finished=$(now_ns)
  client_ms=$(elapsed_ms "$started" "$finished")
  printf '%s' "$response" | jq --argjson clientTotalMs "$client_ms" \
    '. + {clientTotalMs:$clientTotalMs}'
}

for command in "$celld_bin" "$minio_bin" "$mc_bin" curl jq python3; do
  [ -x "$command" ] || command -v "$command" >/dev/null 2>&1 ||
    fail "$command is required"
done
case "$shards:$embedded_workers:$app_workers" in
  *[!0-9:]*|0:*|*:0:*|*:*:0) fail "benchmark worker and shard counts must be positive" ;;
esac
[ "$shards" -le 64 ] || fail "BENCH_SHARDS cannot exceed 64"

setup_started=$(now_ns)
MINIO_ROOT_USER=embeddedbench \
MINIO_ROOT_PASSWORD=embedded-benchmark-secret \
"$minio_bin" server "$bench_dir/minio" --address "127.0.0.1:$minio_port" \
  --console-address "127.0.0.1:$minio_console_port" >"$bench_dir/minio.log" 2>&1 &
minio_pid=$!
for attempt in $(seq 1 300); do
  curl -fsS "http://127.0.0.1:$minio_port/minio/health/live" >/dev/null 2>&1 && break
  kill -0 "$minio_pid" 2>/dev/null || fail "MinIO stopped during startup"
  sleep 0.05
done
kill -0 "$minio_pid" 2>/dev/null || fail "MinIO stopped during startup"
curl -fsS "http://127.0.0.1:$minio_port/minio/health/live" >/dev/null ||
  fail "MinIO did not become ready"
minio_ready=$(now_ns)

MC_CONFIG_DIR=$mc_config "$mc_bin" alias set embedded-benchmark \
  "http://127.0.0.1:$minio_port" embeddedbench embedded-benchmark-secret >/dev/null
MC_CONFIG_DIR=$mc_config "$mc_bin" mb \
  embedded-benchmark/celld-embedded-benchmark >/dev/null
MC_CONFIG_DIR=$mc_config "$mc_bin" admin trace --json embedded-benchmark \
  >"$trace_file" 2>"$bench_dir/trace.log" &
trace_pid=$!
sleep 0.25

celld_started=$(now_ns)
start_celld
wait_celld || fail "embedded benchmark celld did not become ready"
celld_ready=$(now_ns)
initial_cpu_ticks=$(cpu_ticks "$celld_pid")

post_benchmark acks 20 1 4 warmup >/dev/null
sleep 0.25
workload_trace_start=$(trace_lines)

http_ack_result=$(python3 "$repo_dir/examples/nats-queue/benchmark-client.py" \
  --port "$http_port" --samples "$ack_probe_messages" --payload-bytes "$payload_bytes")
sequential_result=$(post_benchmark acks "$sequential_messages" 1 1 sequential)
concurrent_result=$(post_benchmark acks "$concurrent_messages" 1 32 concurrent)
batch_result=$(post_benchmark acks "$batch_messages" 100 1 batch)

work_started=$(now_ns)
work_result=$(post_benchmark work "$work_messages" 100 8 work)
work_published=$(now_ns)
drained=false
for attempt in $(seq 1 6000); do
  queue_status=$(curl -fsS \
    "http://127.0.0.1:$http_port/__celld/queues/status" 2>/dev/null || true)
  drained=$(printf '%s' "$queue_status" | jq -r '
    [.embedded.snapshot.queues[]? | select(.queue == "benchmark-work") |
      .shards[].messages] | (length > 0 and add == 0)' 2>/dev/null || true)
  [ "$drained" = true ] && break
  sleep 0.01
done
[ "$drained" = true ] || fail "embedded work queue did not drain"
work_drained=$(now_ns)
if [ "$app_workers" -eq 1 ]; then
  status=$(curl -fsS \
    "http://127.0.0.1:$http_port/benchmark/status?runId=work" 2>/dev/null || true)
  [ "$(printf '%s' "$status" | jq -r '.complete // false' 2>/dev/null || true)" = true ] ||
    fail "embedded benchmark consumer did not process all messages"
  work_observed=$(now_ns)
else
  status=$(jq -nc --argjson workers "$app_workers" \
    '{instrumentation:"disabled_for_multiple_app_workers",workers:$workers}')
  work_observed=
fi
sleep 0.25
workload_trace_end=$(trace_lines)
workload_s3=$(trace_summary "$workload_trace_start" "$workload_trace_end")

idle_trace_start=$workload_trace_end
sleep "$idle_seconds"
idle_trace_end=$(trace_lines)
idle_s3=$(trace_summary "$idle_trace_start" "$idle_trace_end")
final_cpu_ticks=$(cpu_ticks "$celld_pid")
celld_rss_kib=$(awk '/VmRSS:/ {print $2}' "/proc/$celld_pid/status")
celld_peak_rss_kib=$(awk '/VmHWM:/ {print $2}' "/proc/$celld_pid/status")
cp "$celld_log" "$bench_dir/celld-workload.log"

kill "$celld_pid" 2>/dev/null || true
wait "$celld_pid" 2>/dev/null || true
celld_pid=
mv "$data_dir" "$bench_dir/celld-data-before-restore"
recovery_trace_start=$(trace_lines)
recovery_started=$(now_ns)
start_celld
wait_celld || fail "embedded benchmark celld did not recover from the bucket"
queue_status=$(wait_embedded_snapshot) || fail "embedded shard status did not restore"
recovery_ready=$(now_ns)
sleep 0.25
recovery_trace_end=$(trace_lines)
recovery_s3=$(trace_summary "$recovery_trace_start" "$recovery_trace_end")

kill "$trace_pid" 2>/dev/null || true
wait "$trace_pid" 2>/dev/null || true
trace_pid=
bucket_state=$(MC_CONFIG_DIR=$mc_config "$mc_bin" ls --recursive --json \
  embedded-benchmark/celld-embedded-benchmark | jq -s '
  map(select(.type == "file")) |
  {objects:length,bytes:([.[].size] | add // 0),
   ltxObjects:([.[] | select(.key | endswith(".ltx"))] | length),
   ltxBytes:([.[] | select(.key | endswith(".ltx")) | .size] | add // 0)}')

if [ -n "$work_observed" ]; then
  publish_and_process_ms=$(elapsed_ms "$work_started" "$work_observed")
else
  publish_and_process_ms=null
fi
publish_to_drain_ms=$(elapsed_ms "$work_started" "$work_drained")
post_publish_drain_ms=$(elapsed_ms "$work_published" "$work_drained")
overall_messages_per_second=$(jq -n --argjson count "$work_messages" \
  --argjson duration "$publish_to_drain_ms" \
  'if $duration > 0 then (($count * 1000000 / $duration) | round) / 1000 else null end')
clock_ticks=$(getconf CLK_TCK)
celld_cpu_seconds=$(jq -n --argjson ticks "$((final_cpu_ticks - initial_cpu_ticks))" \
  --argjson frequency "$clock_ticks" '$ticks / $frequency')
cpu_model=$(awk -F: '/model name/ {sub(/^[[:space:]]+/, "", $2); print $2; exit}' /proc/cpuinfo)
cpu_count=$(getconf _NPROCESSORS_ONLN)
memory_bytes=$(awk '/MemTotal:/ {print $2 * 1024}' /proc/meminfo)
generated_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)

result=$(jq -n \
  --arg generatedAt "$generated_at" --arg cpuModel "$cpu_model" \
  --argjson cpuCount "$cpu_count" --argjson memoryBytes "$memory_bytes" \
  --argjson shards "$shards" --argjson embeddedWorkers "$embedded_workers" \
  --argjson appWorkers "$app_workers" \
  --argjson minioReadyMs "$(elapsed_ms "$setup_started" "$minio_ready")" \
  --argjson celldReadyMs "$(elapsed_ms "$celld_started" "$celld_ready")" \
  --argjson totalReadyMs "$(elapsed_ms "$setup_started" "$celld_ready")" \
  --argjson httpAck "$http_ack_result" --argjson sequential "$sequential_result" \
  --argjson concurrent "$concurrent_result" --argjson batch "$batch_result" \
  --argjson workPublish "$work_result" --argjson workStatus "$status" \
  --argjson publishAndProcessMs "$publish_and_process_ms" \
  --argjson publishToDrainMs "$publish_to_drain_ms" \
  --argjson postPublishDrainMs "$post_publish_drain_ms" \
  --argjson overallMessagesPerSecond "$overall_messages_per_second" \
  --argjson workloadS3 "$workload_s3" --argjson idleSeconds "$idle_seconds" \
  --argjson idleS3 "$idle_s3" --argjson recoveryS3 "$recovery_s3" \
  --argjson recoveryMs "$(elapsed_ms "$recovery_started" "$recovery_ready")" \
  --argjson bucketState "$bucket_state" \
  --argjson minioDiskBytes "$(du -sb "$bench_dir/minio" | awk '{print $1}')" \
  --argjson celldRssKiB "$celld_rss_kib" \
  --argjson celldPeakRssKiB "$celld_peak_rss_kib" \
  --argjson celldCpuSeconds "$celld_cpu_seconds" '
  {
    generatedAt:$generatedAt,
    environment:{cpuModel:$cpuModel,cpuCount:$cpuCount,memoryBytes:$memoryBytes,
      topology:"one celld process and one MinIO process on loopback with output-gated embedded queues"},
    backend:{name:"embedded",shards:$shards,workers:$embeddedWorkers,
      appWorkers:$appWorkers,outputGate:true},
    setup:{minioReadyMs:$minioReadyMs,celldReadyAndProvisionedMs:$celldReadyMs,
      totalReadyMs:$totalReadyMs},
    scenarios:{highResolutionHttpAck:$httpAck,sequentialSingleSend:$sequential,
      concurrentSingleSend:$concurrent,batch100:$batch,
      endToEndWork:{publish:$workPublish,consumer:$workStatus,
        publishAndConsumerObservedMs:$publishAndProcessMs,
        publishToDrainMs:$publishToDrainMs,drainAfterPublishMs:$postPublishDrainMs,
        overallMessagesPerSecond:$overallMessagesPerSecond}},
    s3:{workload:$workloadS3,idle:{seconds:$idleSeconds,traffic:$idleS3},
      recovery:{readyAndRestoredMs:$recoveryMs,traffic:$recoveryS3}},
    resourcesAfterRun:($bucketState + {minioDirectoryBytes:$minioDiskBytes,
      celldRssKiB:$celldRssKiB,celldPeakRssKiB:$celldPeakRssKiB,
      celldCpuSeconds:$celldCpuSeconds})
  }')

if [ -n "${BENCH_RESULT_FILE:-}" ]; then
  printf '%s\n' "$result" >"$BENCH_RESULT_FILE"
fi
printf '%s\n' "$result"
