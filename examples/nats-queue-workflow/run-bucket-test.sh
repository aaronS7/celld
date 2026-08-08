#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
minio_bin=${MINIO_BIN:-minio}
mc_bin=${MC_BIN:-mc}
test_dir=$(mktemp -d)
minio_port=${CELLD_WORKFLOW_MINIO_PORT:-19000}
console_port=${CELLD_WORKFLOW_MINIO_CONSOLE_PORT:-19001}
proxy_port=${CELLD_WORKFLOW_S3_PROXY_PORT:-19002}
proxy_control_port=${CELLD_WORKFLOW_S3_PROXY_CONTROL_PORT:-19003}
minio_pid=
proxy_pid=

cleanup() {
  if [ -n "$minio_pid" ]; then kill "$minio_pid" 2>/dev/null || true; fi
  if [ -n "$proxy_pid" ]; then kill "$proxy_pid" 2>/dev/null || true; fi
  if [ -n "$minio_pid" ]; then wait "$minio_pid" 2>/dev/null || true; fi
  if [ -n "$proxy_pid" ]; then wait "$proxy_pid" 2>/dev/null || true; fi
  if [ "${CELLD_KEEP_TEST_DIR:-0}" = 1 ]; then
    echo "Preserved MinIO test directory: $test_dir" >&2
  else
    rm -rf -- "$test_dir"
  fi
}
trap cleanup EXIT INT TERM

for command in "$minio_bin" "$mc_bin" curl python3; do
  command -v "$command" >/dev/null 2>&1 || {
    echo "$command is required" >&2
    exit 1
  }
done

export MINIO_ROOT_USER=celldworkflow
export MINIO_ROOT_PASSWORD=celld-workflow-secret
"$minio_bin" server "$test_dir/minio" --address "127.0.0.1:$minio_port" \
  --console-address "127.0.0.1:$console_port" >"$test_dir/minio.log" 2>&1 &
minio_pid=$!
for attempt in $(seq 1 300); do
  curl -fsS "http://127.0.0.1:$minio_port/minio/health/live" >/dev/null 2>&1 && break
  kill -0 "$minio_pid" 2>/dev/null || {
    sed -n '1,200p' "$test_dir/minio.log" >&2
    exit 1
  }
  sleep 0.05
done
curl -fsS "http://127.0.0.1:$minio_port/minio/health/live" >/dev/null || {
  echo "MinIO did not become ready" >&2
  exit 1
}

"$mc_bin" alias set celld-workflow "http://127.0.0.1:$minio_port" \
  "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
"$mc_bin" mb celld-workflow/celld-workflow-test >/dev/null

python3 "$example_dir/../nats-queue-failure-domain/fault_proxy.py" \
  --port "$proxy_port" --target-port "$minio_port" \
  --control-port "$proxy_control_port" >"$test_dir/s3-proxy.log" 2>&1 &
proxy_pid=$!
for attempt in $(seq 1 200); do
  curl -fsS "http://127.0.0.1:$proxy_control_port/state" >/dev/null 2>&1 && break
  kill -0 "$proxy_pid" 2>/dev/null || exit 1
  sleep 0.05
done
curl -fsS "http://127.0.0.1:$proxy_control_port/state" >/dev/null || {
  echo "S3 fault proxy did not become ready" >&2
  exit 1
}

AWS_ACCESS_KEY_ID=$MINIO_ROOT_USER \
AWS_SECRET_ACCESS_KEY=$MINIO_ROOT_PASSWORD \
AWS_REGION=us-east-1 \
S3_ENDPOINT="http://127.0.0.1:$proxy_port" \
CELLD_WORKFLOW_TEST_BUCKET=celld-workflow-test \
CELLD_WORKFLOW_OUTPUT_GATE=1 \
CELLD_WORKFLOW_FORCE_BUCKET_RESTORE=1 \
CELLD_WORKFLOW_S3_FAULT_CONTROL="http://127.0.0.1:$proxy_control_port" \
CELLD_WORKFLOW_LTX_ROOT=celld-workflow/celld-workflow-test \
CELLD_WORKFLOW_MC_BIN="$mc_bin" \
"$example_dir/run-test.sh"

objects=$("$mc_bin" find celld-workflow/celld-workflow-test --name '*.ltx' | wc -l)
[ "$objects" -gt 0 ] || {
  echo "bucket-backed workflow did not persist LTX state" >&2
  exit 1
}
echo "Bucket-backed transactional workflow tests succeeded."
