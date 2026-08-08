#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/release/celld}
nats_bin=${NATS_SERVER_BIN:-nats-server}
http_port=${CELLD_BENCH_PORT:-18887}
nats_port=${CELLD_BENCH_NATS_PORT:-14422}
nats_monitor_port=${CELLD_BENCH_NATS_MONITOR_PORT:-18422}
nats_cluster_port=${CELLD_BENCH_NATS_CLUSTER_PORT:-16422}
replicas=${BENCH_REPLICAS:-1}
sequential_messages=${BENCH_SEQUENTIAL_MESSAGES:-500}
concurrent_messages=${BENCH_CONCURRENT_MESSAGES:-5000}
batch_messages=${BENCH_BATCH_MESSAGES:-10000}
work_messages=${BENCH_WORK_MESSAGES:-10000}
payload_bytes=${BENCH_PAYLOAD_BYTES:-256}
ack_probe_messages=${BENCH_ACK_PROBE_MESSAGES:-300}
demo_dir=$(mktemp -d)
celld_log=$demo_dir/celld.log
nats_pid_1=
nats_pid_2=
nats_pid_3=
celld_pid=

cleanup() {
  if [ -n "$celld_pid" ]; then kill "$celld_pid" 2>/dev/null || true; fi
  if [ -n "$celld_pid" ]; then wait "$celld_pid" 2>/dev/null || true; fi
  for pid in "$nats_pid_1" "$nats_pid_2" "$nats_pid_3"; do
    if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; fi
  done
  for pid in "$nats_pid_1" "$nats_pid_2" "$nats_pid_3"; do
    if [ -n "$pid" ]; then wait "$pid" 2>/dev/null || true; fi
  done
  rm -rf -- "$demo_dir"
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  for log in "$demo_dir"/nats-*.log; do
    if [ -f "$log" ]; then sed -n '1,200p' "$log" >&2 || true; fi
  done
  sed -n '1,240p' "$celld_log" >&2 || true
  exit 1
}

now_ns() {
  date +%s%N
}

elapsed_ms() {
  echo $((($2 - $1) / 1000000))
}

start_nats_node() {
  index=$1
  client_port=$((nats_port + index - 1))
  monitor_port=$((nats_monitor_port + index - 1))
  log=$demo_dir/nats-$index.log
  store=$demo_dir/jetstream-$index
  if [ "$replicas" -eq 1 ]; then
    "$nats_bin" -js --server_name nats-1 \
      -a 127.0.0.1 -p "$client_port" -m "$monitor_port" \
      -sd "$store" >"$log" 2>&1 &
  else
    route_port=$((nats_cluster_port + index - 1))
    routes=
    for peer in 1 2 3; do
      if [ "$peer" -ne "$index" ]; then
        if [ -n "$routes" ]; then routes=$routes,; fi
        routes=${routes}nats://127.0.0.1:$((nats_cluster_port + peer - 1))
      fi
    done
    "$nats_bin" -js --server_name "nats-$index" \
      -a 127.0.0.1 -p "$client_port" -m "$monitor_port" \
      --cluster_name CELLD_QUEUE_BENCH \
      --cluster "nats://127.0.0.1:$route_port" \
      --routes "$routes" -sd "$store" >"$log" 2>&1 &
  fi
  started_pid=$!
}

wait_nats_ready() {
  index=$1
  pid=$2
  log=$demo_dir/nats-$index.log
  attempt=0
  until grep -q "Server is ready" "$log" 2>/dev/null; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 200 ] || ! kill -0 "$pid" 2>/dev/null; then
      fail "nats-server $index did not start"
    fi
    sleep 0.05
  done
}

wait_nats_cluster() {
  if [ "$replicas" -eq 1 ]; then return 0; fi
  for index in 1 2 3; do
    monitor_port=$((nats_monitor_port + index - 1))
    ready=0
    for attempt in $(seq 1 400); do
      state=$(curl -fsS "http://127.0.0.1:$monitor_port/jsz" 2>/dev/null || true)
      cluster_ready=$(printf '%s' "$state" | jq -r \
        '(.meta_cluster.cluster_size == 3) and
         ((.meta_cluster.leader // "") != "")' 2>/dev/null || true)
      routes_ready=$(curl -fsS "http://127.0.0.1:$monitor_port/routez" \
        2>/dev/null | jq -r '.num_routes >= 2' 2>/dev/null || true)
      if [ "$cluster_ready" = true ] && [ "$routes_ready" = true ]; then
        ready=1
        break
      fi
      sleep 0.05
    done
    if [ "$ready" -ne 1 ]; then fail "three-node NATS cluster did not form"; fi
  done
}

wait_queue_replicas() {
  if [ "$replicas" -eq 1 ]; then return 0; fi
  for attempt in $(seq 1 1200); do
    state_1=$(curl -fsS \
      "http://127.0.0.1:$nats_monitor_port/jsz?streams=true&consumers=true&config=true" \
      2>/dev/null || echo '{}')
    state_2=$(curl -fsS \
      "http://127.0.0.1:$((nats_monitor_port + 1))/jsz?streams=true&consumers=true&config=true" \
      2>/dev/null || echo '{}')
    state_3=$(curl -fsS \
      "http://127.0.0.1:$((nats_monitor_port + 2))/jsz?streams=true&consumers=true&config=true" \
      2>/dev/null || echo '{}')
    current=$(printf '%s\n%s\n%s\n' "$state_1" "$state_2" "$state_3" | jq -sr '
      [to_entries[] |
        {server: ("nats-" + ((.key + 1) | tostring)), state: .value}] as $nodes |
      [$nodes[] as $node |
        $node.state.account_details[].stream_detail[]? |
        select(.cluster.leader == $node.server)] as $leader_streams |
      [$nodes[] as $node |
        $node.state.account_details[].stream_detail[].consumer_detail[]? |
        select(.cluster.leader == $node.server)] as $leader_consumers |
      (($leader_streams | length) == 8) and
      all($leader_streams[];
        (((.cluster.replicas // []) | length) == 2) and
        all(.cluster.replicas[]?; .current == true and .offline != true)) and
      (($leader_consumers | length) == 3) and
      all($leader_consumers[];
        (((.cluster.replicas // []) | length) == 2) and
        all(.cluster.replicas[]?; .current == true and .offline != true))' \
      2>/dev/null || true)
    if [ "$current" = true ]; then return 0; fi
    sleep 0.05
  done
  fail "queue stream or consumer replicas did not become current"
}

nats_memory_kib() {
  field=$1
  total=0
  for pid in "$nats_pid_1" "$nats_pid_2" "$nats_pid_3"; do
    if [ -n "$pid" ]; then
      value=$(awk -v field="$field" '$1 == field ":" {print $2}' "/proc/$pid/status")
      total=$((total + value))
    fi
  done
  echo "$total"
}

process_cpu_ticks() {
  awk '{print $14 + $15}' "/proc/$1/stat"
}

nats_cpu_ticks() {
  total=0
  for pid in "$nats_pid_1" "$nats_pid_2" "$nats_pid_3"; do
    if [ -n "$pid" ]; then
      value=$(process_cpu_ticks "$pid")
      total=$((total + value))
    fi
  done
  echo "$total"
}

nats_varz_total() {
  field=$1
  total=0
  for index in $(seq 1 "$replicas"); do
    monitor_port=$((nats_monitor_port + index - 1))
    value=$(curl -fsS "http://127.0.0.1:$monitor_port/varz" | \
      jq -r --arg field "$field" '.[$field] // 0')
    total=$((total + value))
  done
  echo "$total"
}

post_benchmark() {
  target=$1
  count=$2
  batch_size=$3
  concurrency=$4
  run_id=$5
  body=$(jq -nc \
    --arg target "$target" \
    --arg runId "$run_id" \
    --argjson count "$count" \
    --argjson batchSize "$batch_size" \
    --argjson concurrency "$concurrency" \
    --argjson payloadBytes "$payload_bytes" \
    '{target:$target,runId:$runId,count:$count,batchSize:$batchSize,
      concurrency:$concurrency,payloadBytes:$payloadBytes}')
  started=$(now_ns)
  response=$(curl -fsS -X POST "http://127.0.0.1:$http_port/benchmark/publish" \
    -H 'content-type: application/json' --data "$body")
  finished=$(now_ns)
  client_ms=$(elapsed_ms "$started" "$finished")
  printf '%s' "$response" | jq --argjson clientTotalMs "$client_ms" \
    '. + {clientTotalMs:$clientTotalMs}'
}

run_work_benchmark() {
  target=$1
  queue=$2
  consumer_batch_size=$3
  run_id=$4

  echo "Measuring consumer batch size $consumer_batch_size..." >&2
  work_started=$(now_ns)
  work_result=$(post_benchmark "$target" "$work_messages" 100 8 "$run_id")
  work_published=$(now_ns)

  status=
  complete=0
  for attempt in $(seq 1 6000); do
    status=$(curl -fsS \
      "http://127.0.0.1:$http_port/benchmark/status?runId=$run_id" \
      2>/dev/null || true)
    if [ -n "$status" ] && \
        [ "$(printf '%s' "$status" | jq -r '.complete // false')" = true ]; then
      complete=1
      break
    fi
    sleep 0.01
  done
  if [ "$complete" -ne 1 ]; then
    fail "batch-size-$consumer_batch_size consumer did not process all messages"
  fi
  unique=$(printf '%s' "$status" | jq -r '.unique // 0')
  if [ "$unique" -ne "$work_messages" ]; then
    fail "batch-size-$consumer_batch_size consumer lost messages: expected $work_messages, observed $unique"
  fi
  work_observed=$(now_ns)

  drained=0
  for attempt in $(seq 1 3000); do
    queue_messages=$(curl -fsS \
      "http://127.0.0.1:$nats_monitor_port/jsz?streams=true&consumers=true" \
      2>/dev/null | jq \
      '[.account_details[].stream_detail[]? |
        select(((.consumer_detail // []) | length) > 0) |
        .state.messages] | add // 0' 2>/dev/null || true)
    if [ "${queue_messages:-1}" -eq 0 ]; then
      drained=1
      break
    fi
    sleep 0.01
  done
  if [ "$drained" -ne 1 ]; then
    fail "batch-size-$consumer_batch_size work queue did not drain"
  fi
  work_drained=$(now_ns)

  publish_and_process_ms=$(elapsed_ms "$work_started" "$work_observed")
  publish_to_drain_ms=$(elapsed_ms "$work_started" "$work_drained")
  post_publish_drain_ms=$(elapsed_ms "$work_published" "$work_drained")
  drain_messages_per_second=$(jq -n \
    --argjson count "$work_messages" \
    --argjson duration "$publish_to_drain_ms" \
    'if $duration > 0 then (($count * 1000000 / $duration) | round) / 1000 else null end')
  ack_confirmation=
  for attempt in $(seq 1 200); do
    ack_confirmation=$(python3 "$example_dir/benchmark-histogram.py" \
      --url "http://127.0.0.1:$http_port/__celld/metrics" --queue "$queue")
    if [ "$(printf '%s' "$ack_confirmation" | jq -r '.supported')" != true ]; then
      break
    fi
    observed_confirmations=$(printf '%s' "$ack_confirmation" | \
      jq -r '([.outcomes[].count] | add) // 0')
    if [ "$observed_confirmations" -ge "$work_messages" ]; then
      break
    fi
    sleep 0.01
  done
  if [ "$(printf '%s' "$ack_confirmation" | jq -r '.supported')" = true ]; then
    accepted=$(printf '%s' "$ack_confirmation" | \
      jq -r '.outcomes.accepted.count // 0')
    failed=$(printf '%s' "$ack_confirmation" | \
      jq -r '.outcomes.failed.count // 0')
    if [ "$accepted" -ne "$work_messages" ] || [ "$failed" -ne 0 ]; then
      fail "batch-size-$consumer_batch_size ACK confirmations were incomplete: accepted=$accepted failed=$failed"
    fi
  fi

  jq -n \
    --argjson configuredBatchSize "$consumer_batch_size" \
    --argjson publish "$work_result" \
    --argjson consumer "$status" \
    --argjson ackConfirmation "$ack_confirmation" \
    --argjson publishAndProcessMs "$publish_and_process_ms" \
    --argjson publishToDrainMs "$publish_to_drain_ms" \
    --argjson postPublishDrainMs "$post_publish_drain_ms" \
    --argjson drainMessagesPerSecond "$drain_messages_per_second" \
    '{
      configuredConsumerBatchSize: $configuredBatchSize,
      noLoss: ($consumer.unique == $consumer.expected),
      publish: $publish,
      consumer: $consumer,
      confirmedAck: $ackConfirmation,
      publishAndConsumerObservedMs: $publishAndProcessMs,
      publishToJetStreamDrainMs: $publishToDrainMs,
      drainAfterPublishMs: $postPublishDrainMs,
      drainMessagesPerSecond: $drainMessagesPerSecond
    }'
}

if [ ! -x "$celld_bin" ]; then
  echo "Build celld first: cargo build --release -p celld" >&2
  exit 1
fi
if ! command -v "$nats_bin" >/dev/null 2>&1; then
  echo "nats-server is required; set NATS_SERVER_BIN to its path" >&2
  exit 1
fi
if ! command -v jq >/dev/null 2>&1; then
  echo "jq is required by the queue benchmark" >&2
  exit 1
fi
if ! command -v python3 >/dev/null 2>&1; then
  echo "python3 is required by the high-resolution ACK probe" >&2
  exit 1
fi
case "$replicas" in
  1|3) ;;
  *) echo "BENCH_REPLICAS must be 1 or 3" >&2; exit 1 ;;
esac

echo "Starting temporary R$replicas JetStream and celld processes..." >&2
setup_started=$(now_ns)
nats_started=$(now_ns)
start_nats_node 1
nats_pid_1=$started_pid
if [ "$replicas" -eq 3 ]; then
  start_nats_node 2
  nats_pid_2=$started_pid
  start_nats_node 3
  nats_pid_3=$started_pid
fi
wait_nats_ready 1 "$nats_pid_1"
if [ "$replicas" -eq 3 ]; then
  wait_nats_ready 2 "$nats_pid_2"
  wait_nats_ready 3 "$nats_pid_3"
fi
wait_nats_cluster
nats_ready=$(now_ns)

nats_urls=
for index in $(seq 1 "$replicas"); do
  if [ -n "$nats_urls" ]; then nats_urls=$nats_urls,; fi
  nats_urls=${nats_urls}nats://127.0.0.1:$((nats_port + index - 1))
done

celld_started=$(now_ns)
CELLD_TEST_SCRIPT_PATH=$example_dir/benchmark.js \
CELLD_TEST_QUEUE_BINDINGS=BENCH_ACKS=benchmark-acks,BENCH_WORK_1=benchmark-work-1,BENCH_WORK_10=benchmark-work-10,BENCH_WORK=benchmark-work \
CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"benchmark-work-1","max_batch_size":1,"max_batch_timeout":1,"max_retries":3},{"queue":"benchmark-work-10","max_batch_size":10,"max_batch_timeout":1,"max_retries":3},{"queue":"benchmark-work","max_batch_size":100,"max_batch_timeout":1,"max_retries":3}]' \
CELLD_TEST_QUEUE_POLICIES='[{"queue":"benchmark-acks","max_bytes":536870912,"max_messages":1000000},{"queue":"benchmark-work-1","max_bytes":536870912,"max_messages":1000000},{"queue":"benchmark-work-10","max_bytes":536870912,"max_messages":1000000},{"queue":"benchmark-work","max_bytes":536870912,"max_messages":1000000}]' \
CELLD_NATS_URLS=$nats_urls \
CELLD_NATS_NAMESPACE=celld-benchmark-r$replicas \
CELLD_NATS_REPLICAS=$replicas \
CELLD_NATS_PUBLISH_CONCURRENCY=32 \
CELLD_WORKERS=1 \
RUST_LOG=celld=warn \
"$celld_bin" --listen 127.0.0.1:$http_port >"$celld_log" 2>&1 &
celld_pid=$!

attempt=0
while :; do
  root_response=$(curl -fsS "http://127.0.0.1:$http_port/" 2>/dev/null || true)
  case "$root_response" in
    *'"benchmark"'*) break ;;
  esac
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 300 ] || ! kill -0 "$celld_pid" 2>/dev/null; then
    fail "celld benchmark Worker did not start"
  fi
  sleep 0.05
done
wait_queue_replicas
celld_ready=$(now_ns)

nats_setup_ms=$(elapsed_ms "$nats_started" "$nats_ready")
celld_setup_ms=$(elapsed_ms "$celld_started" "$celld_ready")
total_setup_ms=$(elapsed_ms "$setup_started" "$celld_ready")
setup_state=$(curl -fsS \
  "http://127.0.0.1:$nats_monitor_port/jsz?streams=true&consumers=true&config=true")
setup_streams=$(printf '%s' "$setup_state" | \
  jq '[.account_details[].stream_detail[]?] | length')
setup_consumers=$(printf '%s' "$setup_state" | \
  jq '[.account_details[].stream_detail[].consumer_detail[]?] | length')

echo "Warming up the runtime and NATS connection..." >&2
post_benchmark acks 100 1 8 warmup >/dev/null

clock_ticks=$(getconf CLK_TCK)
celld_cpu_ticks_started=$(process_cpu_ticks "$celld_pid")
nats_cpu_ticks_started=$(nats_cpu_ticks)
nats_in_msgs_started=$(nats_varz_total in_msgs)
nats_out_msgs_started=$(nats_varz_total out_msgs)
nats_in_bytes_started=$(nats_varz_total in_bytes)
nats_out_bytes_started=$(nats_varz_total out_bytes)
benchmark_started=$(now_ns)

echo "Measuring HTTP-to-persistence-ACK latency with a high-resolution client..." >&2
http_ack_result=$(python3 "$example_dir/benchmark-client.py" \
  --port "$http_port" --samples "$ack_probe_messages" \
  --payload-bytes "$payload_bytes")

echo "Measuring sequential persistence ACK latency..." >&2
sequential_result=$(post_benchmark acks "$sequential_messages" 1 1 sequential)

echo "Measuring 32-way concurrent sends..." >&2
concurrent_result=$(post_benchmark acks "$concurrent_messages" 1 32 concurrent)

echo "Measuring sendBatch(100) throughput..." >&2
batch_result=$(post_benchmark acks "$batch_messages" 100 1 batch)

echo "Measuring publish, handler, confirmed ACK, and drain by consumer batch size..." >&2
work_1_result=$(run_work_benchmark work1 benchmark-work-1 1 work-batch-1)
work_10_result=$(run_work_benchmark work10 benchmark-work-10 10 work-batch-10)
work_100_result=$(run_work_benchmark work benchmark-work 100 work-batch-100)

benchmark_finished=$(now_ns)
celld_cpu_ticks_finished=$(process_cpu_ticks "$celld_pid")
nats_cpu_ticks_finished=$(nats_cpu_ticks)
nats_in_msgs_finished=$(nats_varz_total in_msgs)
nats_out_msgs_finished=$(nats_varz_total out_msgs)
nats_in_bytes_finished=$(nats_varz_total in_bytes)
nats_out_bytes_finished=$(nats_varz_total out_bytes)
benchmark_window_ms=$(elapsed_ms "$benchmark_started" "$benchmark_finished")
celld_cpu_ms=$(((celld_cpu_ticks_finished - celld_cpu_ticks_started) * 1000 / clock_ticks))
nats_cpu_ms=$(((nats_cpu_ticks_finished - nats_cpu_ticks_started) * 1000 / clock_ticks))
total_cpu_ms=$((celld_cpu_ms + nats_cpu_ms))
aggregate_cpu_percent=$(jq -n \
  --argjson cpuMs "$total_cpu_ms" --argjson wallMs "$benchmark_window_ms" \
  'if $wallMs > 0 then (($cpuMs * 100000 / $wallMs) | round) / 1000 else null end')
nats_in_messages=$((nats_in_msgs_finished - nats_in_msgs_started))
nats_out_messages=$((nats_out_msgs_finished - nats_out_msgs_started))
nats_in_bytes=$((nats_in_bytes_finished - nats_in_bytes_started))
nats_out_bytes=$((nats_out_bytes_finished - nats_out_bytes_started))

final_state=$(curl -fsS \
  "http://127.0.0.1:$nats_monitor_port/jsz?streams=true&consumers=true&config=true")
stored_messages=$(printf '%s' "$final_state" | \
  jq '[.account_details[].stream_detail[]?.state.messages] | add // 0')
stored_bytes=$(printf '%s' "$final_state" | \
  jq '[.account_details[].stream_detail[]?.state.bytes] | add // 0')
jetstream_disk_bytes=$(du -sb "$demo_dir"/jetstream-* | awk '{total += $1} END {print total}')
celld_rss_kib=$(awk '/VmRSS:/ {print $2}' "/proc/$celld_pid/status")
celld_peak_rss_kib=$(awk '/VmHWM:/ {print $2}' "/proc/$celld_pid/status")
nats_rss_kib=$(nats_memory_kib VmRSS)
nats_peak_rss_kib=$(nats_memory_kib VmHWM)
cpu_model=$(awk -F: '/model name/ {sub(/^[[:space:]]+/, "", $2); print $2; exit}' /proc/cpuinfo)
cpu_count=$(getconf _NPROCESSORS_ONLN)
memory_bytes=$(awk '/MemTotal:/ {print $2 * 1024}' /proc/meminfo)
nats_version=$($nats_bin -v | awk '{print $2}')
celld_version_output=$($celld_bin --version)
celld_version=$(printf '%s' "$celld_version_output" | awk '{print $2}')
case "$celld_version_output" in
  *'(debug)'*) celld_profile=debug ;;
  *) celld_profile=release ;;
esac
generated_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
if [ "$replicas" -eq 1 ]; then
  topology="one celld process and one file-backed NATS server on loopback with R1 streams"
else
  topology="one celld process and three file-backed NATS servers on loopback with R3 streams"
fi

result=$(jq -n \
  --arg generatedAt "$generated_at" \
  --arg cpuModel "$cpu_model" \
  --arg natsVersion "$nats_version" \
  --arg celldVersion "$celld_version" \
  --arg celldProfile "$celld_profile" \
  --arg topology "$topology" \
  --argjson cpuCount "$cpu_count" \
  --argjson memoryBytes "$memory_bytes" \
  --argjson replicas "$replicas" \
  --argjson natsSetupMs "$nats_setup_ms" \
  --argjson celldSetupMs "$celld_setup_ms" \
  --argjson totalSetupMs "$total_setup_ms" \
  --argjson streams "$setup_streams" \
  --argjson consumers "$setup_consumers" \
  --argjson httpAck "$http_ack_result" \
  --argjson sequential "$sequential_result" \
  --argjson concurrent "$concurrent_result" \
  --argjson batch "$batch_result" \
  --argjson work1 "$work_1_result" \
  --argjson work10 "$work_10_result" \
  --argjson work100 "$work_100_result" \
  --argjson benchmarkWindowMs "$benchmark_window_ms" \
  --argjson celldCpuMs "$celld_cpu_ms" \
  --argjson natsCpuMs "$nats_cpu_ms" \
  --argjson aggregateCpuPercent "$aggregate_cpu_percent" \
  --argjson natsInMessages "$nats_in_messages" \
  --argjson natsOutMessages "$nats_out_messages" \
  --argjson natsInBytes "$nats_in_bytes" \
  --argjson natsOutBytes "$nats_out_bytes" \
  --argjson storedMessages "$stored_messages" \
  --argjson storedBytes "$stored_bytes" \
  --argjson jetstreamDiskBytes "$jetstream_disk_bytes" \
  --argjson celldRssKiB "$celld_rss_kib" \
  --argjson celldPeakRssKiB "$celld_peak_rss_kib" \
  --argjson natsRssKiB "$nats_rss_kib" \
  --argjson natsPeakRssKiB "$nats_peak_rss_kib" \
  '{
    generatedAt: $generatedAt,
    environment: {
      cpuModel: $cpuModel,
      cpuCount: $cpuCount,
      memoryBytes: $memoryBytes,
      celldVersion: $celldVersion,
      celldProfile: $celldProfile,
      natsVersion: $natsVersion,
      topology: $topology,
      replicas: $replicas,
      natsProcesses: $replicas
    },
    setup: {
      natsReadyMs: $natsSetupMs,
      celldReadyAndProvisionedMs: $celldSetupMs,
      totalReadyMs: $totalSetupMs,
      streams: $streams,
      consumers: $consumers
    },
    scenarios: {
      highResolutionHttpAck: $httpAck,
      sequentialSingleSend: $sequential,
      concurrentSingleSend: $concurrent,
      batch100: $batch,
      endToEndWork: $work100,
      endToEndWorkByConsumerBatchSize: {
        "1": $work1,
        "10": $work10,
        "100": $work100
      }
    },
    resourcesAfterRun: {
      benchmarkWindowMs: $benchmarkWindowMs,
      celldCpuMs: $celldCpuMs,
      natsCpuMs: $natsCpuMs,
      aggregateCpuPercent: $aggregateCpuPercent,
      retainedProducerOnlyMessages: $storedMessages,
      retainedStreamBytes: $storedBytes,
      jetstreamDirectoryBytes: $jetstreamDiskBytes,
      celldRssKiB: $celldRssKiB,
      celldPeakRssKiB: $celldPeakRssKiB,
      natsRssKiB: $natsRssKiB,
      natsPeakRssKiB: $natsPeakRssKiB,
      natsProtocolTraffic: {
        aggregateAcrossNodes: true,
        inMessages: $natsInMessages,
        outMessages: $natsOutMessages,
        inBytes: $natsInBytes,
        outBytes: $natsOutBytes
      }
    }
  }')

if [ -n "${BENCH_RESULT_FILE:-}" ]; then
  printf '%s\n' "$result" >"$BENCH_RESULT_FILE"
fi
printf '%s\n' "$result"
