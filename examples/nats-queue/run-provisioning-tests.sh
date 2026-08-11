#!/bin/sh
set -eu

example_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_dir=$(CDPATH= cd -- "$example_dir/../.." && pwd)
celld_bin=${CELLD_BIN:-$repo_dir/target/debug/celld}
nats_bin=${NATS_SERVER_BIN:-nats-server}
test_dir=$(mktemp -d)
nats_port=${CELLD_PROVISIONING_NATS_PORT:-14622}
base_http_port=${CELLD_PROVISIONING_PORT:-19087}
scenario=${CELLD_PROVISIONING_SCENARIO:-all}
nats_pid=
pids=

cleanup() {
  for pid in $pids; do kill "$pid" 2>/dev/null || true; done
  for pid in $pids; do wait "$pid" 2>/dev/null || true; done
  if [ -n "$nats_pid" ]; then kill "$nats_pid" 2>/dev/null || true; fi
  if [ -n "$nats_pid" ]; then wait "$nats_pid" 2>/dev/null || true; fi
  if [ "${CELLD_KEEP_TEST_DIR:-0}" = 1 ]; then
    echo "Preserved provisioning test directory: $test_dir" >&2
  else
    rm -rf -- "$test_dir"
  fi
}
trap cleanup EXIT INT TERM

fail() {
  echo "$1" >&2
  for log in "$test_dir"/*.log; do
    [ -f "$log" ] && sed -n '1,200p' "$log" >&2 || true
  done
  exit 1
}

evidence() {
  printf 'PASS %s\n' "$1"
}

wait_ready() {
  port=$1
  pid=$2
  for attempt in $(seq 1 300); do
    curl -fsS "http://127.0.0.1:$port/__celld/ready" >/dev/null 2>&1 && return 0
    kill -0 "$pid" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

write_nats_config() {
  include_old=$1
  users=$(jq -nc \
    --slurpfile permissions "$test_dir/permissions.json" \
    --argjson includeOld "$include_old" '
      [{user:"provisioner",password:"provision-secret",
        permissions:{publish:{allow:[">"]},subscribe:{allow:[">"]}}}] +
      (if $includeOld then
        [{user:"runtime-old",password:"runtime-old-secret",permissions:$permissions[0]}]
       else [] end) +
      [{user:"runtime-new",password:"runtime-new-secret",permissions:$permissions[0]}]')
  jq -n \
    --arg listen "127.0.0.1:$nats_port" \
    --arg store "$test_dir/jetstream" \
    --argjson users "$users" \
    '{listen:$listen,jetstream:{store_dir:$store},authorization:{users:$users}}' \
    >"$test_dir/nats.json"
}

start_node() {
  index=$1
  user=$2
  password=$3
  port=$((base_http_port + index - 1))
  CELLD_TEST_SCRIPT_PATH=$example_dir/benchmark.js \
  CELLD_TEST_QUEUE_ARTIFACT_ID=provisioning-artifact \
  CELLD_TEST_QUEUE_BINDINGS=BENCH_WORK=jobs,BENCH_ACKS=jobs \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"jobs","max_batch_size":20,"max_batch_timeout":1,"max_retries":3}]' \
  CELLD_TEST_QUEUE_POLICIES='[{"queue":"jobs","max_bytes":10485760,"max_messages":10000}]' \
  CELLD_NATS_URLS="nats://$user:$password@127.0.0.1:$nats_port" \
  CELLD_NATS_NAMESPACE=provisioning-test \
  CELLD_NATS_REPLICAS=1 \
  CELLD_NATS_MODE=runtime \
  CELLD_QUEUE_DEPLOYMENT_GENERATION=deploy-1 \
  CELLD_WORKERS=1 \
  RUST_LOG=celld=warn \
  "$celld_bin" --listen "127.0.0.1:$port" >"$test_dir/celld-$index.log" 2>&1 &
  started_pid=$!
  pids="$pids $started_pid"
  wait_ready "$port" "$started_pid" || fail "runtime node $index did not become ready"
}

expect_runtime_failure() {
  label=$1
  policies=$2
  expected_code=$3
  port=$((base_http_port + 20))
  CELLD_TEST_SCRIPT_PATH=$example_dir/benchmark.js \
  CELLD_TEST_QUEUE_ARTIFACT_ID=provisioning-artifact \
  CELLD_TEST_QUEUE_BINDINGS=BENCH_WORK=jobs,BENCH_ACKS=jobs \
  CELLD_TEST_QUEUE_CONSUMERS='[{"queue":"jobs","max_batch_size":20,"max_batch_timeout":1,"max_retries":3}]' \
  CELLD_TEST_QUEUE_POLICIES="$policies" \
  CELLD_NATS_URLS="nats://runtime-old:runtime-old-secret@127.0.0.1:$nats_port" \
  CELLD_NATS_NAMESPACE=provisioning-test \
  CELLD_NATS_REPLICAS=1 \
  CELLD_NATS_MODE=runtime \
  CELLD_QUEUE_DEPLOYMENT_GENERATION=deploy-1 \
  RUST_LOG=celld=warn \
  "$celld_bin" --listen "127.0.0.1:$port" >"$test_dir/$label.log" 2>&1 &
  failed_pid=$!
  for attempt in $(seq 1 200); do
    kill -0 "$failed_pid" 2>/dev/null || break
    sleep 0.05
  done
  if kill -0 "$failed_pid" 2>/dev/null; then
    kill "$failed_pid" 2>/dev/null || true
    wait "$failed_pid" 2>/dev/null || true
    fail "$label runtime unexpectedly stayed running"
  fi
  if wait "$failed_pid"; then fail "$label runtime unexpectedly exited successfully"; fi
  grep -q "$expected_code" "$test_dir/$label.log" ||
    fail "$label runtime did not report $expected_code"
}

probe_runtime_permissions() {
  probe_user=$1
  probe_password=$2
  expected_lifecycle_generation=$3
  expected_idle_after_seconds=$4
  python3 "$example_dir/runtime-permission-probe.py" --port "$nats_port" \
    --user "$probe_user" --password "$probe_password" \
    --provisioner-user provisioner --provisioner-password provision-secret \
    --control-bucket "$control_bucket" --control-resource "$control_resource" \
    --expected-plan-generation deploy-1 \
    --expected-lifecycle-generation "$expected_lifecycle_generation" \
    --expected-lifecycle-idle-after-seconds "$expected_idle_after_seconds"
}

provisioner_queue_cmd() {
  CELLD_NATS_URLS="nats://provisioner:provision-secret@127.0.0.1:$nats_port" \
  CELLD_NATS_ALLOW_INSECURE=on \
    "$celld_bin" queues "$@" --development
}

if [ ! -x "$celld_bin" ]; then fail "build celld first"; fi
for command in "$nats_bin" jq curl python3; do
  command -v "$command" >/dev/null 2>&1 || fail "$command is required"
done
case "$scenario" in
  all|control-permissions) ;;
  *) fail "CELLD_PROVISIONING_SCENARIO must be all or control-permissions" ;;
esac

jq -n '[{queue:"jobs",max_bytes:10485760,max_messages:10000}]' \
  >"$test_dir/policies.json"
jq -n '[{queue:"jobs",max_batch_size:20,max_batch_timeout:1,max_retries:3,artifact_id:"provisioning-artifact"}]' \
  >"$test_dir/consumers.json"
"$celld_bin" queues plan --namespace provisioning-test \
  --policies "$test_dir/policies.json" --consumers "$test_dir/consumers.json" \
  --replicas 1 --generation deploy-1 >"$test_dir/plan.json"
"$celld_bin" queues permissions --plan "$test_dir/plan.json" \
  >"$test_dir/permissions.json"
"$celld_bin" queues permissions --plan "$test_dir/plan.json" --legacy-only \
  >"$test_dir/permissions-legacy.json"
control_bucket=$(jq -er '"CELLD_Q_ADMIN_" + (.namespace_digest[0:12] | ascii_upcase)' \
  "$test_dir/plan.json")
control_resource=$(jq -er '.resources[] | select(.logical_queue == "jobs") | .primary.name' \
  "$test_dir/plan.json")
control_subject="\$KV.$control_bucket.control.$control_resource"
ack_subject="\$KV.$control_bucket.ack.$control_resource.>"
member_subject="\$KV.$control_bucket.member.$control_resource.>"
control_deny="\$KV.$control_bucket.control.>"
lifecycle_subject="\$KV.$control_bucket.lifecycle.$control_resource"
lifecycle_get="\$JS.API.DIRECT.GET.KV_$control_bucket.$lifecycle_subject"
lifecycle_operation_subject="$lifecycle_subject.operation"
lifecycle_operation_get="\$JS.API.DIRECT.GET.KV_$control_bucket.$lifecycle_operation_subject"
lifecycle_get_prefix="\$JS.API.DIRECT.GET.KV_$control_bucket.\$KV.$control_bucket.lifecycle."
lifecycle_deny="\$KV.$control_bucket.lifecycle.>"
jq -e --arg control "$control_subject" --arg ack "$ack_subject" \
  --arg member "$member_subject" --arg deny "$control_deny" \
  --arg lifecycleGet "$lifecycle_get" \
  --arg lifecycleOperationGet "$lifecycle_operation_get" \
  --arg lifecycleGetPrefix "$lifecycle_get_prefix" \
  --arg lifecycleDeny "$lifecycle_deny" '
    (.subscribe.allow | index($control)) != null and
    (.publish.allow | index($ack)) != null and
    (.publish.allow | index($member)) != null and
    (.publish.deny | index($deny)) != null and
    (.publish.allow | index($lifecycleGet)) != null and
    (.publish.allow | index($lifecycleOperationGet)) != null and
    ([.publish.allow[] | select(startswith($lifecycleGetPrefix))] | sort) ==
      ([$lifecycleGet, $lifecycleOperationGet] | sort) and
    (.publish.deny | index($lifecycleDeny)) != null' \
  "$test_dir/permissions.json" >/dev/null ||
  fail "runtime permissions did not grant exact lifecycle reads while denying lifecycle writes"
jq -e --arg control "$control_subject" --arg ack "$ack_subject" \
  --arg member "$member_subject" --arg lifecycleGet "$lifecycle_get" \
  --arg lifecycleOperationGet "$lifecycle_operation_get" \
  --arg lifecycleGetPrefix "$lifecycle_get_prefix" '
    (.subscribe.allow | index($control)) == null and
    (.publish.allow | index($ack)) == null and
    (.publish.allow | index($member)) == null and
    (.publish.allow | index($lifecycleGet)) == null and
    (.publish.allow | index($lifecycleOperationGet)) == null and
    ([.publish.allow[] | select(startswith($lifecycleGetPrefix))] | length) == 0' \
  "$test_dir/permissions-legacy.json" >/dev/null ||
  fail "legacy-only runtime permissions unexpectedly enabled distributed control"
evidence "permission shape: lifecycle and current-operation direct-gets are queue-exact, lifecycle writes are denied, and legacy-only omits distributed control"

write_nats_config true
"$nats_bin" -c "$test_dir/nats.json" >"$test_dir/nats.log" 2>&1 &
nats_pid=$!
for attempt in $(seq 1 200); do
  grep -q "Server is ready" "$test_dir/nats.log" 2>/dev/null && break
  sleep 0.05
done
grep -q "Server is ready" "$test_dir/nats.log" || fail "NATS did not start"

expect_runtime_failure missing-resource \
  '[{"queue":"jobs","max_bytes":10485760,"max_messages":10000}]' \
  QUEUE_RESOURCE_MISSING

CELLD_NATS_URLS="nats://provisioner:provision-secret@127.0.0.1:$nats_port" \
CELLD_NATS_ALLOW_INSECURE=on \
"$celld_bin" queues reconcile --development --plan "$test_dir/plan.json" \
  >"$test_dir/reconcile-1.json" || fail "initial privileged reconcile failed"
jq -e '.deployment_generation == "deploy-1" and .changes == 3' \
  "$test_dir/reconcile-1.json" >/dev/null || fail "initial reconcile audit was incorrect"

CELLD_NATS_URLS="nats://provisioner:provision-secret@127.0.0.1:$nats_port" \
CELLD_NATS_ALLOW_INSECURE=on \
"$celld_bin" queues reconcile --development --plan "$test_dir/plan.json" \
  >"$test_dir/reconcile-2.json" || fail "idempotent privileged reconcile failed"
jq -e '.changes == 0' "$test_dir/reconcile-2.json" >/dev/null ||
  fail "second reconcile was not idempotent"

reconcile_pids=
for suffix in a b; do
  CELLD_NATS_URLS="nats://provisioner:provision-secret@127.0.0.1:$nats_port" \
  CELLD_NATS_ALLOW_INSECURE=on \
  "$celld_bin" queues reconcile --development --plan "$test_dir/plan.json" \
    >"$test_dir/reconcile-concurrent-$suffix.json" &
  reconcile_pids="$reconcile_pids $!"
done
for pid in $reconcile_pids; do
  wait "$pid" || fail "concurrent queue reconcile failed"
done
for suffix in a b; do
  jq -e '.deployment_generation == "deploy-1" and .changes == 0' \
    "$test_dir/reconcile-concurrent-$suffix.json" >/dev/null ||
    fail "concurrent reconcile audit was incorrect"
done

expect_runtime_failure mismatched-resource \
  '[{"queue":"jobs","max_bytes":10485760,"max_messages":9999}]' \
  QUEUE_RESOURCE_MISMATCH

if grep -F -e provision-secret -e runtime-old-secret -e runtime-new-secret \
  "$test_dir"/plan.json "$test_dir"/reconcile-*.json >/dev/null; then
  fail "queue plan or audit output contained a credential"
fi

CELLD_NATS_URLS="nats://runtime-old:runtime-old-secret@127.0.0.1:$nats_port" \
CELLD_NATS_ALLOW_INSECURE=on \
"$celld_bin" queues diff --development --plan "$test_dir/plan.json" \
  >"$test_dir/runtime-diff.json" || fail "runtime read-only diff failed"
jq -e '.ok and (.changes | length == 0)' "$test_dir/runtime-diff.json" >/dev/null ||
  fail "runtime credentials could not inspect the declared resources"
probe_runtime_permissions runtime-old runtime-old-secret 1 1800
if CELLD_NATS_URLS="nats://runtime-old:runtime-old-secret@127.0.0.1:$nats_port" \
  CELLD_NATS_ALLOW_INSECURE=on \
  "$celld_bin" queues pause --development --plan "$test_dir/plan.json" \
    --queue jobs --ingress-only >/dev/null 2>&1; then
  fail "runtime credentials authorized a lifecycle mutation"
fi
pause_state=$(CELLD_NATS_URLS="nats://provisioner:provision-secret@127.0.0.1:$nats_port" \
  CELLD_NATS_ALLOW_INSECURE=on \
  "$celld_bin" queues describe --development --plan "$test_dir/plan.json" \
    --queue jobs | jq -r '.pause.ingress')
[ "$pause_state" = false ] || fail "denied lifecycle mutation changed queue state"
evidence "live ACL: runtime read valid control/lifecycle records, persisted member/ACK records, and could not mutate lifecycle, authority, or management state"

if [ "$scenario" = control-permissions ]; then
  echo "Queue distributed-control permission example succeeded."
  exit 0
fi

start_node 1 runtime-old runtime-old-secret
start_node 2 runtime-old runtime-old-secret
start_node 3 runtime-old runtime-old-secret

body='{"target":"work","runId":"provisioning","count":300,"batchSize":20,"concurrency":4,"payloadBytes":32}'
curl -fsS -X POST "http://127.0.0.1:$base_http_port/benchmark/publish" \
  -H 'content-type: application/json' --data "$body" >"$test_dir/publish.json"
jq -e '.count == 300' "$test_dir/publish.json" >/dev/null || fail "publish failed"

for attempt in $(seq 1 400); do
  total=0
  for index in 1 2 3; do
    port=$((base_http_port + index - 1))
    count=$(curl -fsS "http://127.0.0.1:$port/benchmark/status?runId=provisioning" \
      2>/dev/null | jq -r '.unique // 0' 2>/dev/null || echo 0)
    total=$((total + count))
  done
  [ "$total" -eq 300 ] && break
  sleep 0.05
done
if [ "$total" -ne 300 ]; then
  for index in 1 2 3; do
    port=$((base_http_port + index - 1))
    curl -fsS "http://127.0.0.1:$port/benchmark/status?runId=provisioning" \
      >"$test_dir/status-$index.json" 2>/dev/null || true
    curl -fsS "http://127.0.0.1:$port/__celld/queues/status" \
      >"$test_dir/queue-status-$index.json" 2>/dev/null || true
  done
  fail "three runtime-only nodes processed $total of 300 messages"
fi

# Rotate one node at a time onto the overlapping credential.
old_pids=$pids
pids=
index=0
for pid in $old_pids; do
  index=$((index + 1))
  kill "$pid"
  wait "$pid" 2>/dev/null || true
  start_node "$index" runtime-new runtime-new-secret
done
write_nats_config false
kill -HUP "$nats_pid"
sleep 0.25
probe_runtime_permissions runtime-new runtime-new-secret 1 1800

# Change only lifecycle policy while deliberately reusing the deployment label.
# The independent durable generation must still advance exactly once.
jq -n '[{queue:"jobs",max_bytes:10485760,max_messages:10000,
  lifecycle:{idle_after_seconds:3600}}]' >"$test_dir/policies-lifecycle-v2.json"
"$celld_bin" queues plan --namespace provisioning-test \
  --policies "$test_dir/policies-lifecycle-v2.json" \
  --consumers "$test_dir/consumers.json" --replicas 1 --generation deploy-1 \
  >"$test_dir/plan-lifecycle-v2.json"
jq -e --slurpfile baseline "$test_dir/plan.json" '
    .deployment_generation == "deploy-1" and
    .resources[0].primary.name == $baseline[0].resources[0].primary.name and
    .resources[0].policy.lifecycle.idle_after_seconds == 3600 and
    .resources[0].primary == $baseline[0].resources[0].primary and
    .resources[0].dlq == $baseline[0].resources[0].dlq and
    .resources[0].consumer == $baseline[0].resources[0].consumer' \
  "$test_dir/plan-lifecycle-v2.json" >/dev/null ||
  fail "lifecycle policy test plan changed a live resource or deployment label"
CELLD_NATS_URLS="nats://provisioner:provision-secret@127.0.0.1:$nats_port" \
CELLD_NATS_ALLOW_INSECURE=on \
"$celld_bin" queues reconcile --development --plan "$test_dir/plan-lifecycle-v2.json" \
  >"$test_dir/reconcile-lifecycle-v2.json" ||
  fail "lifecycle policy reconcile with reused deployment label failed"
jq -e '.deployment_generation == "deploy-1" and .changes == 0' \
  "$test_dir/reconcile-lifecycle-v2.json" >/dev/null ||
  fail "lifecycle-only reconcile unexpectedly changed JetStream resources"
probe_runtime_permissions runtime-new runtime-new-secret 2 3600
evidence "lifecycle generation: policy-only reconcile advanced generation 1 -> 2 while deploy-1 and live resources stayed unchanged"

# A privileged, explicitly confirmed fixture overwrites the fresh test bucket
# with a partial record. Describe must fail closed; reconcile seals corruption
# evidence; repair then requires exact revision/generation/digest guards.
python3 "$example_dir/runtime-permission-probe.py" --port "$nats_port" \
  --user runtime-new --password runtime-new-secret \
  --provisioner-user provisioner --provisioner-password provision-secret \
  --control-bucket "$control_bucket" --control-resource "$control_resource" \
  --expected-plan-generation deploy-1 --expected-lifecycle-generation 2 \
  --expected-lifecycle-idle-after-seconds 3600 \
  --install-invalid-lifecycle-fixture --confirm-fixture-overwrite
provisioner_queue_cmd lifecycle-describe --plan "$test_dir/plan-lifecycle-v2.json" \
  --queue jobs >"$test_dir/lifecycle-invalid.json"
jq -e '
    .record_status == "invalid" and
    .effective_state == "repair_required" and
    .repairable == false and
    .repair_projection.observed_generation == 2 and
    .repair_projection.reason == "decode_failed"' \
  "$test_dir/lifecycle-invalid.json" >/dev/null ||
  fail "partial lifecycle record was not described as fail-closed and invalid"

provisioner_queue_cmd reconcile --plan "$test_dir/plan-lifecycle-v2.json" \
  >"$test_dir/reconcile-lifecycle-corruption.json" ||
  fail "reconcile did not seal corrupt lifecycle evidence"
jq -e '.deployment_generation == "deploy-1" and .changes == 0' \
  "$test_dir/reconcile-lifecycle-corruption.json" >/dev/null ||
  fail "corruption normalization unexpectedly changed live resources"
provisioner_queue_cmd lifecycle-describe --plan "$test_dir/plan-lifecycle-v2.json" \
  --queue jobs >"$test_dir/lifecycle-repair-required.json"
jq -e '
    .record_status == "valid" and
    .effective_state == "repair_required" and
    .repairable == true and
    .record.generation == 3 and
    .repair_guard.expected_revision == .revision and
    .repair_guard.expected_generation == .record.generation and
    .repair_guard.expected_config_digest == .record.config_digest' \
  "$test_dir/lifecycle-repair-required.json" >/dev/null ||
  fail "sealed repair-required lifecycle record did not expose exact repair guards"
repair_revision=$(jq -er '.repair_guard.expected_revision' \
  "$test_dir/lifecycle-repair-required.json")
repair_generation=$(jq -er '.repair_guard.expected_generation' \
  "$test_dir/lifecycle-repair-required.json")
repair_digest=$(jq -er '.repair_guard.expected_config_digest' \
  "$test_dir/lifecycle-repair-required.json")
if provisioner_queue_cmd lifecycle-repair --plan "$test_dir/plan-lifecycle-v2.json" \
  --queue jobs --expected-revision "$repair_revision" \
  --expected-generation "$repair_generation" \
  --expected-config-digest "$repair_digest" >/dev/null 2>&1; then
  fail "lifecycle repair accepted an unconfirmed operation"
fi
if provisioner_queue_cmd lifecycle-repair --plan "$test_dir/plan-lifecycle-v2.json" \
  --queue jobs --expected-revision "$repair_revision" \
  --expected-generation $((repair_generation - 1)) \
  --expected-config-digest "$repair_digest" --confirm-repair-required \
  >/dev/null 2>&1; then
  fail "lifecycle repair accepted a stale generation guard"
fi
provisioner_queue_cmd lifecycle-repair --plan "$test_dir/plan-lifecycle-v2.json" \
  --queue jobs --expected-revision "$repair_revision" \
  --expected-generation "$repair_generation" \
  --expected-config-digest "$repair_digest" --confirm-repair-required \
  >"$test_dir/lifecycle-repaired.json" || fail "guarded lifecycle repair failed"
jq -e '
    .action == "queue_lifecycle_repair" and
    .state == "active" and
    .previous_revision == $revision and
    .previous_generation == 3 and .generation == 4 and
    .config_digest == $digest' \
  --argjson revision "$repair_revision" --arg digest "$repair_digest" \
  "$test_dir/lifecycle-repaired.json" >/dev/null ||
  fail "guarded lifecycle repair returned incorrect evidence"
provisioner_queue_cmd lifecycle-describe --plan "$test_dir/plan-lifecycle-v2.json" \
  --queue jobs >"$test_dir/lifecycle-active.json"
jq -e '
    .record_status == "valid" and .effective_state == "active" and
    .repairable == false and .matches_desired_config == true and
    .record.generation == 4 and .record.repair == null' \
  "$test_dir/lifecycle-active.json" >/dev/null ||
  fail "repaired lifecycle record was not valid, active, and generation-bound"
if grep -F -e provision-secret -e runtime-old-secret -e runtime-new-secret \
  "$test_dir"/plan*.json "$test_dir"/reconcile*.json \
  "$test_dir"/lifecycle*.json >/dev/null; then
  fail "lifecycle plan, audit, or repair evidence contained a credential"
fi
evidence "lifecycle repair: partial state failed closed, corruption evidence was sealed, stale/unconfirmed guards failed, and exact CAS repair activated generation 4"

echo "Queue provisioning and runtime credential tests succeeded."
