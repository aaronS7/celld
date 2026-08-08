#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
nats_bin=${NATS_SERVER_BIN:-nats-server}
demo_dir=$(mktemp -d)
nats_1_pid=
nats_2_pid=
nats_3_pid=
celld_a_pid=
celld_b_pid=

cleanup() {
  for pid in "$celld_a_pid" "$celld_b_pid"; do
    if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; fi
  done
  for pid in "$celld_a_pid" "$celld_b_pid"; do
    if [ -n "$pid" ]; then wait "$pid" 2>/dev/null || true; fi
  done
  for pid in "$nats_1_pid" "$nats_2_pid" "$nats_3_pid"; do
    if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; fi
  done
  for pid in "$nats_1_pid" "$nats_2_pid" "$nats_3_pid"; do
    if [ -n "$pid" ]; then wait "$pid" 2>/dev/null || true; fi
  done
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
  echo "jq is required by the cluster checks" >&2
  exit 1
fi

start_nats() {
  index=$1
  client_port=$((14300 + index))
  cluster_port=$((16300 + index))
  monitor_port=$((18300 + index))
  routes=
  for peer in 1 2 3; do
    if [ "$peer" -ne "$index" ]; then
      if [ -n "$routes" ]; then routes="$routes,"; fi
      routes="${routes}nats://127.0.0.1:$((16300 + peer))"
    fi
  done
  "$nats_bin" -js --server_name "nats-$index" \
    -a 127.0.0.1 -p "$client_port" -m "$monitor_port" \
    --cluster_name CELLD_QUEUE_TEST \
    --cluster "nats://127.0.0.1:$cluster_port" \
    --routes "$routes" \
    -sd "$demo_dir/nats-$index" \
    >"$demo_dir/nats-$index.log" 2>&1 &
  started_pid=$!
}

wait_nats_cluster() {
  for monitor_port in 18301 18302 18303; do
    ready=0
    for attempt in $(seq 1 200); do
      routes_ready=$(curl -fsS "http://127.0.0.1:$monitor_port/routez" \
        2>/dev/null | jq -r '.num_routes >= 2' 2>/dev/null || true)
      jetstream_ready=$(curl -fsS "http://127.0.0.1:$monitor_port/jsz" \
        2>/dev/null | jq -r \
        '(.meta_cluster.cluster_size == 3) and ((.meta_cluster.leader // "") != "")' \
        2>/dev/null || true)
      if [ "$routes_ready" = true ] && [ "$jetstream_ready" = true ]; then
        ready=1
        break
      fi
      sleep 0.1
    done
    if [ "$ready" -ne 1 ]; then
      echo "NATS cluster did not form on monitor port $monitor_port" >&2
      sed -n '1,200p' "$demo_dir/nats-1.log" >&2
      sed -n '1,200p' "$demo_dir/nats-2.log" >&2
      sed -n '1,200p' "$demo_dir/nats-3.log" >&2
      exit 1
    fi
  done
}

wait_queue_raft_groups_current() {
  for attempt in $(seq 1 600); do
    stream_ready=0
    consumer_ready=0
    for index in 1 2 3; do
      monitor_port=$((18300 + index))
      state=$(curl -fsS \
        "http://127.0.0.1:$monitor_port/jsz?streams=true&consumers=true&config=true" \
        2>/dev/null || true)
      stream_current=$(printf '%s' "$state" | \
        jq -r --arg local_server "nats-$index" '
          [.account_details[].stream_detail[] |
            select(.name | startswith("CELLD_Q_"))] as $streams |
          (($streams | length) > 0) and
          all($streams[];
            (.cluster.leader == $local_server) and
            (((.cluster.replicas // []) | length) == 2) and
            all(.cluster.replicas[]?; .current == true))' 2>/dev/null || true)
      if [ "$stream_current" = true ]; then
        stream_ready=1
      fi
      consumer_current=$(printf '%s' "$state" | \
        jq -r --arg local_server "nats-$index" '
          [.account_details[].stream_detail[] |
            select(.name | startswith("CELLD_Q_")) |
            .consumer_detail[]?] as $consumers |
          (($consumers | length) > 0) and
          all($consumers[];
            (.cluster.leader == $local_server) and
            (((.cluster.replicas // []) | length) == 2) and
            all(.cluster.replicas[]?; .current == true))' 2>/dev/null || true)
      if [ "$consumer_current" = true ]; then
        consumer_ready=1
      fi
    done
    if [ "$stream_ready" -eq 1 ] && [ "$consumer_ready" -eq 1 ]; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

start_celld() {
  name=$1
  port=$2
  log=$3
  CELLD_TEST_SCRIPT_PATH=$example_dir/index.js \
  CELLD_TEST_QUEUE_BINDINGS=TASKS=invoice-analysis-v3 \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"invoice-analysis-v3","max_batch_size":10,"max_batch_timeout":1,"max_retries":3}]' \
  CELLD_TEST_QUEUE_POLICIES='[{"queue":"invoice-analysis-v3","max_bytes":67108864,"max_messages":10000}]' \
  CELLD_NATS_URLS=nats://127.0.0.1:14301,nats://127.0.0.1:14302,nats://127.0.0.1:14303 \
  CELLD_NATS_NAMESPACE=cluster-demo \
  CELLD_NATS_REPLICAS=3 \
  CELLD_NATS_ACK_WAIT_S=6 \
  CELLD_NATS_SHUTDOWN_GRACE_S=1 \
  CELLD_WORKERS=1 \
  RUST_LOG=celld=info \
  "$celld_bin" --listen "127.0.0.1:$port" >"$log" 2>&1 &
  started_pid=$!

  ready=0
  for attempt in $(seq 1 150); do
    response=$(curl -fsS "http://127.0.0.1:$port/" 2>/dev/null || true)
    case "$response" in *'"enqueue"'*) ready=1; break;; esac
    sleep 0.1
  done
  if [ "$ready" -ne 1 ]; then
    echo "celld node $name did not start" >&2
    sed -n '1,240p' "$log" >&2
    exit 1
  fi
}

start_nats 1
nats_1_pid=$started_pid
start_nats 2
nats_2_pid=$started_pid
start_nats 3
nats_3_pid=$started_pid
wait_nats_cluster

start_celld A 18791 "$demo_dir/celld-a.log"
celld_a_pid=$started_pid

echo "Graceful handoff response:"
curl -fsS -X POST http://127.0.0.1:18791/enqueue \
  -H 'content-type: application/json' \
  --data '{"handoff":true,"sleepUntilAttempt":1,"sleepMs":10000}'
echo
for attempt in $(seq 1 100); do
  ack_pending=$(curl -fsS \
    'http://127.0.0.1:18301/jsz?streams=true&consumers=true' 2>/dev/null | \
    jq '[.account_details[].stream_detail[].consumer_detail[]?.num_ack_pending] | add // 0' \
    2>/dev/null || true)
  if [ "${ack_pending:-0}" -ge 1 ]; then break; fi
  if [ "$attempt" -eq 100 ]; then
    echo "slow queue handler did not start" >&2
    sed -n '1,240p' "$demo_dir/celld-a.log" >&2
    exit 1
  fi
  sleep 0.1
done
kill -TERM "$celld_a_pid"
wait "$celld_a_pid"
celld_a_pid=

start_celld B 18792 "$demo_dir/celld-b.log"
celld_b_pid=$started_pid
handoff_complete=0
for attempt in $(seq 1 150); do
  processed_b=$(curl -fsS http://127.0.0.1:18792/processed)
  if jq -e 'any(.[]; .attempts == 2 and .body.input.handoff == true)' \
      >/dev/null 2>&1 <<EOF
$processed_b
EOF
  then
    handoff_complete=1
    break
  fi
  sleep 0.1
done
if [ "$handoff_complete" -ne 1 ]; then
  echo "in-flight message was not handed off after graceful shutdown" >&2
  sed -n '1,240p' "$demo_dir/celld-b.log" >&2
  exit 1
fi
echo "Graceful handoff observed on attempt 2."

start_celld A 18791 "$demo_dir/celld-a-2.log"
celld_a_pid=$started_pid

first_batch=$(jq -nc '[range(0;40) | {sequence: .}]')
curl -fsS -X POST http://127.0.0.1:18792/enqueue-batch \
  -H 'content-type: application/json' --data "$first_batch" >/dev/null

complete=0
for attempt in $(seq 1 200); do
  processed_a=$(curl -fsS http://127.0.0.1:18791/processed)
  processed_b=$(curl -fsS http://127.0.0.1:18792/processed)
  unique_sequences=$(jq -s \
    '[(.[0][]), (.[1][])] | map(select(.body.input.sequence != null)) | map(.body.input.sequence) | unique | length' <<EOF
$processed_a
$processed_b
EOF
)
  if [ "$unique_sequences" -eq 40 ]; then complete=1; break; fi
  sleep 0.1
done
if [ "$complete" -ne 1 ]; then
  echo "two celld nodes did not consume all 40 unique messages" >&2
  exit 1
fi
echo "Two-node delivery: 40/40 unique messages."

if ! wait_queue_raft_groups_current; then
  echo "the queue stream and consumer did not establish a current R3 baseline" >&2
  exit 1
fi

leader=$(curl -fsS 'http://127.0.0.1:18301/jsz?streams=true&config=true' | \
  jq -r '.account_details[].stream_detail[] |
    select(.name | startswith("CELLD_Q_")) |
    select((.cluster.leader // "") != "") | .cluster.leader' | \
  head -1)
case "$leader" in
  nats-1) kill "$nats_1_pid"; wait "$nats_1_pid" 2>/dev/null || true; nats_1_pid=; live_monitor=18302 ;;
  nats-2) kill "$nats_2_pid"; wait "$nats_2_pid" 2>/dev/null || true; nats_2_pid=; live_monitor=18301 ;;
  nats-3) kill "$nats_3_pid"; wait "$nats_3_pid" 2>/dev/null || true; nats_3_pid=; live_monitor=18301 ;;
  *) echo "could not identify the queue stream leader: $leader" >&2; exit 1 ;;
esac

new_leader=
for attempt in $(seq 1 150); do
  new_leader=$(curl -fsS \
    "http://127.0.0.1:$live_monitor/jsz?streams=true&config=true" 2>/dev/null | \
    jq -r '.account_details[].stream_detail[] |
      select(.name | startswith("CELLD_Q_")) |
      select((.cluster.leader // "") != "") | .cluster.leader' | \
    head -1 || true)
  if [ -n "$new_leader" ] && [ "$new_leader" != "$leader" ]; then break; fi
  sleep 0.1
done
if [ -z "$new_leader" ] || [ "$new_leader" = "$leader" ]; then
  echo "R3 stream did not elect a replacement leader" >&2
  exit 1
fi

second_batch=$(jq -nc '[range(40;60) | {sequence: .}]')
curl -fsS -X POST http://127.0.0.1:18792/enqueue-batch \
  -H 'content-type: application/json' --data "$second_batch" >/dev/null
complete=0
for attempt in $(seq 1 200); do
  processed_a=$(curl -fsS http://127.0.0.1:18791/processed)
  processed_b=$(curl -fsS http://127.0.0.1:18792/processed)
  unique_sequences=$(jq -s \
    '[(.[0][]), (.[1][])] | map(select(.body.input.sequence != null)) | map(.body.input.sequence) | unique | length' <<EOF
$processed_a
$processed_b
EOF
)
  if [ "$unique_sequences" -eq 60 ]; then complete=1; break; fi
  sleep 0.1
done
if [ "$complete" -ne 1 ]; then
  echo "publishing or consumption failed after the NATS leader stopped" >&2
  exit 1
fi
echo "R3 leader failover: 20 additional messages delivered through $new_leader."

case "$leader" in
  nats-1) start_nats 1; nats_1_pid=$started_pid ;;
  nats-2) start_nats 2; nats_2_pid=$started_pid ;;
  nats-3) start_nats 3; nats_3_pid=$started_pid ;;
esac
wait_nats_cluster
if ! wait_queue_raft_groups_current; then
  echo "the restarted NATS node did not rejoin every queue RAFT group" >&2
  for monitor_port in 18301 18302 18303; do
    curl -fsS "http://127.0.0.1:$monitor_port/jsz?streams=true&consumers=true&config=true" \
      2>/dev/null | jq '.account_details[].stream_detail[] |
      select(.name | startswith("CELLD_Q_")) |
        {name, cluster, consumers: [.consumer_detail[]? | {name, cluster}]}' >&2 || true
  done
  sed -n '1,240p' "$demo_dir/nats-1.log" >&2
  sed -n '1,240p' "$demo_dir/nats-2.log" >&2
  sed -n '1,240p' "$demo_dir/nats-3.log" >&2
  exit 1
fi
echo "Stopped NATS member rejoined and all R3 replicas are current."

curl -fsS -X POST http://127.0.0.1:18792/enqueue \
  -H 'content-type: application/json' \
  --data '{"restart":true,"sleepUntilAttempt":1,"sleepMs":10000}' >/dev/null
for attempt in $(seq 1 100); do
  ack_pending=$(curl -fsS \
    'http://127.0.0.1:18301/jsz?streams=true&consumers=true' 2>/dev/null | \
    jq '[.account_details[].stream_detail[].consumer_detail[]?.num_ack_pending] | add // 0' \
    2>/dev/null || true)
  if [ "${ack_pending:-0}" -ge 1 ]; then break; fi
  if [ "$attempt" -eq 100 ]; then
    echo "restart persistence message was not delivered before shutdown" >&2
    exit 1
  fi
  sleep 0.1
done

kill -TERM "$celld_a_pid" "$celld_b_pid"
wait "$celld_a_pid" 2>/dev/null || true
wait "$celld_b_pid" 2>/dev/null || true
celld_a_pid=
celld_b_pid=
kill "$nats_1_pid" "$nats_2_pid" "$nats_3_pid"
wait "$nats_1_pid" 2>/dev/null || true
wait "$nats_2_pid" 2>/dev/null || true
wait "$nats_3_pid" 2>/dev/null || true
nats_1_pid=
nats_2_pid=
nats_3_pid=

start_nats 1
nats_1_pid=$started_pid
start_nats 2
nats_2_pid=$started_pid
start_nats 3
nats_3_pid=$started_pid
wait_nats_cluster
if ! wait_queue_raft_groups_current; then
  echo "R3 queue RAFT groups did not recover after the complete NATS restart" >&2
  exit 1
fi
start_celld B 18792 "$demo_dir/celld-b-restart.log"
celld_b_pid=$started_pid
restart_complete=0
for attempt in $(seq 1 150); do
  processed_b=$(curl -fsS http://127.0.0.1:18792/processed)
  if jq -e 'any(.[]; .attempts >= 2 and .body.input.restart == true)' \
      >/dev/null 2>&1 <<EOF
$processed_b
EOF
  then
    restart_complete=1
    break
  fi
  sleep 0.1
done
if [ "$restart_complete" -ne 1 ]; then
  echo "queued work did not survive a complete NATS cluster restart" >&2
  sed -n '1,240p' "$demo_dir/celld-b-restart.log" >&2
  exit 1
fi
echo "Queued work survived a complete three-node NATS restart."
echo "End-to-end clustered NATS queue checks succeeded."
