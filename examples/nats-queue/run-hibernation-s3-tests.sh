#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
minio_bin=${MINIO_BIN:-minio}
mc_bin=${MC_BIN:-mc}
test_dir=$(mktemp -d)
minio_port=${CELLD_HIBERNATION_MINIO_PORT:-19120}
console_port=${CELLD_HIBERNATION_MINIO_CONSOLE_PORT:-19121}
proxy_port=${CELLD_HIBERNATION_S3_PROXY_PORT:-19122}
proxy_control_port=${CELLD_HIBERNATION_S3_PROXY_CONTROL_PORT:-19123}
bucket=celld-hibernation-test
alias_name=celld-hibernation
minio_pid=
proxy_pid=

cleanup() {
  [ -n "$proxy_pid" ] && kill "$proxy_pid" 2>/dev/null || true
  [ -n "$minio_pid" ] && kill "$minio_pid" 2>/dev/null || true
  [ -n "$proxy_pid" ] && wait "$proxy_pid" 2>/dev/null || true
  [ -n "$minio_pid" ] && wait "$minio_pid" 2>/dev/null || true
  if [ "${CELLD_KEEP_TEST_DIR:-0}" = 1 ]; then
    echo "Preserved hibernation S3 test directory: $test_dir" >&2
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

for command in "$minio_bin" "$mc_bin" curl python3 cargo; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done

export MINIO_ROOT_USER=celldhibernation
export MINIO_ROOT_PASSWORD=celld-hibernation-secret
"$minio_bin" server "$test_dir/minio" --address "127.0.0.1:$minio_port" \
  --console-address "127.0.0.1:$console_port" >"$test_dir/minio.log" 2>&1 &
minio_pid=$!
for attempt in $(seq 1 300); do
  curl -fsS "http://127.0.0.1:$minio_port/minio/health/live" >/dev/null 2>&1 && break
  kill -0 "$minio_pid" 2>/dev/null || fail "MinIO stopped before becoming ready"
  sleep 0.05
done
curl -fsS "http://127.0.0.1:$minio_port/minio/health/live" >/dev/null ||
  fail "MinIO did not become ready"

"$mc_bin" alias set "$alias_name" "http://127.0.0.1:$minio_port" \
  "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
"$mc_bin" mb "$alias_name/$bucket" >/dev/null

python3 "$example_dir/../nats-queue-failure-domain/fault_proxy.py" \
  --port "$proxy_port" --target-port "$minio_port" \
  --control-port "$proxy_control_port" >"$test_dir/s3-proxy.log" 2>&1 &
proxy_pid=$!
for attempt in $(seq 1 200); do
  curl -fsS "http://127.0.0.1:$proxy_control_port/state" >/dev/null 2>&1 && break
  kill -0 "$proxy_pid" 2>/dev/null || fail "S3 fault proxy stopped before becoming ready"
  sleep 0.05
done
curl -fsS "http://127.0.0.1:$proxy_control_port/state" >/dev/null ||
  fail "S3 fault proxy did not become ready"

AWS_ACCESS_KEY_ID=$MINIO_ROOT_USER \
AWS_SECRET_ACCESS_KEY=$MINIO_ROOT_PASSWORD \
AWS_REGION=us-east-1 \
S3_ENDPOINT="http://127.0.0.1:$proxy_port" \
CELLD_QUEUE_ARCHIVE_TEST_S3_ROOT="s3://$bucket/store-contract" \
cargo test -p celld --lib s3_archive_store_is_immutable_and_publishes_manifest_last \
  -- --ignored --nocapture

AWS_ACCESS_KEY_ID=$MINIO_ROOT_USER \
AWS_SECRET_ACCESS_KEY=$MINIO_ROOT_PASSWORD \
AWS_REGION=us-east-1 \
S3_ENDPOINT="http://127.0.0.1:$proxy_port" \
CELLD_LIFECYCLE_SCENARIO=s3 \
CELLD_LIFECYCLE_REPLICAS=${CELLD_LIFECYCLE_REPLICAS:-1} \
CELLD_LIFECYCLE_ARCHIVE_TARGET="s3://$bucket/lifecycle/archive" \
CELLD_LIFECYCLE_S3_FAULT_CONTROL="http://127.0.0.1:$proxy_control_port" \
CELLD_LIFECYCLE_S3_MC_ALIAS=$alias_name \
CELLD_LIFECYCLE_MC_BIN="$mc_bin" \
"$example_dir/run-lifecycle-tests.sh"

"$mc_bin" stat "$alias_name/$bucket/lifecycle/archive/manifest.json" >/dev/null ||
  fail "completed lifecycle archive manifest is absent from MinIO"
echo "Queue hibernation S3 tests succeeded."
