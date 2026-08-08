#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
minio_bin=${MINIO_BIN:-minio}
mc_bin=${MC_BIN:-mc}
test_dir=$(mktemp -d)
minio_port=${CELLD_EMBEDDED_MINIO_PORT:-19200}
console_port=${CELLD_EMBEDDED_MINIO_CONSOLE_PORT:-19201}
proxy_port=${CELLD_EMBEDDED_S3_PROXY_PORT:-19202}
proxy_control_port=${CELLD_EMBEDDED_S3_PROXY_CONTROL_PORT:-19203}
minio_pid=
proxy_pid=

cleanup() {
  if [ -n "$minio_pid" ]; then kill "$minio_pid" 2>/dev/null || true; fi
  if [ -n "$proxy_pid" ]; then kill "$proxy_pid" 2>/dev/null || true; fi
  if [ -n "$minio_pid" ]; then wait "$minio_pid" 2>/dev/null || true; fi
  if [ -n "$proxy_pid" ]; then wait "$proxy_pid" 2>/dev/null || true; fi
  if [ "${CELLD_KEEP_TEST_DIR:-0}" = 1 ]; then
    echo "Preserved embedded MinIO test directory: $test_dir" >&2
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

export MINIO_ROOT_USER=celldembedded
export MINIO_ROOT_PASSWORD=celld-embedded-secret
export MC_CONFIG_DIR=$test_dir/mc-config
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

for attempt in $(seq 1 100); do
  "$mc_bin" alias set celld-embedded "http://127.0.0.1:$minio_port" \
    "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1 && break
  sleep 0.05
done
"$mc_bin" alias set celld-embedded "http://127.0.0.1:$minio_port" \
  "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
"$mc_bin" mb celld-embedded/celld-embedded-test >/dev/null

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
CELLD_EMBEDDED_TEST_BUCKET=celld-embedded-test \
CELLD_EMBEDDED_OUTPUT_GATE=1 \
CELLD_EMBEDDED_FORCE_BUCKET_RESTORE=1 \
CELLD_EMBEDDED_S3_FAULT_CONTROL="http://127.0.0.1:$proxy_control_port" \
CELLD_EMBEDDED_LTX_ROOT=celld-embedded/celld-embedded-test \
CELLD_EMBEDDED_MC_BIN="$mc_bin" \
CELLD_EMBEDDED_TEST_PORT=${CELLD_EMBEDDED_BUCKET_TEST_PORT:-19204} \
"$example_dir/run-test.sh"

objects=$("$mc_bin" find celld-embedded/celld-embedded-test --name '*.ltx' | wc -l)
[ "$objects" -gt 0 ] || {
  echo "bucket-backed embedded queue did not persist LTX state" >&2
  exit 1
}
echo "Bucket-backed embedded queue fault tests succeeded."
