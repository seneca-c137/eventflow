#!/usr/bin/env bash
set -euo pipefail

require_commands() {
    local command_name
    for command_name in "$@"; do
        if ! command -v "$command_name" >/dev/null 2>&1; then
            printf 'Required command is missing: %s\n' "$command_name" >&2
            exit 1
        fi
    done
}

repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
mode=${1:-all}
case "$mode" in
    all|workers|api) ;;
    *) printf 'Usage: %s [all|workers|api]\n' "$0" >&2; exit 2 ;;
esac

scratch=$(mktemp -d)
stage="Worker setup"
finish_report() {
    local code=$?
    if (( code == 0 )); then
        printf '\nPASS  All requested checks passed (%s).\n' "$mode"
    else
        printf '\nFAIL  Stopped at %s (exit %s). Later checks skipped.\n' "$stage" "$code" >&2
    fi
    rm -rf -- "$scratch"
}
trap finish_report EXIT
printf 'EVENTFLOW  /  Phase 1 smoke test  /  %s\n' "$mode"

if [[ "$mode" != api ]]; then
    require_commands javac java timeout
    printf 'Compiling ReadyEventQueue and EventWorkers with Java 21...\n'
    javac --release 21 -d "$scratch" \
        "$repo_dir/src/main/java/com/eventflow/queue/EventQueue.java" \
        "$repo_dir/src/main/java/com/eventflow/queue/ReadyEventQueue.java" \
        "$repo_dir/src/main/java/com/eventflow/executor/EventWorkers.java" \
        "$repo_dir/scripts/WorkerSmokeTest.java"
    stage="FIFO and worker checks"
    timeout -k 2s 25s java -cp "$scratch" WorkerSmokeTest || {
        result=$?
        if [[ "$result" == 124 || "$result" == 137 ]]; then
            printf 'Worker test timed out. Check the last printed step, queue.take() and close().\n' >&2
        fi
        exit "$result"
    }
    if [[ "$mode" == workers ]]; then
        exit 0
    fi
fi

stage="API prerequisites"
require_commands curl docker jq
compose=(docker compose -f "$repo_dir/infrastructure/compose.yaml")
base_url=${EVENTFLOW_BASE_URL:-http://localhost:8080}
endpoint=${base_url%/}/api/events
event_id="evt-smoke-$(date +%s)-$$-$RANDOM"
invalid_event_id="$event_id-invalid"

if ! "${compose[@]}" exec -T postgres pg_isready -q -U eventflow -d eventflow; then
    printf 'Could not reach PostgreSQL through Docker Compose. Check Docker access and that the service is running.\n' >&2
    exit 1
fi

response_file="$scratch/response"
printf '\nHTTP admission and status\n  Endpoint       %s\n  Event ID       %s\n' "$endpoint" "$event_id"
printf '  Sample         ORDER_CREATED | HIGH | 250000 INR minor units\n'
printf '  Lifecycle      Admission starts PENDING. Wait for RabbitMQ processing before retrying.\n'
printf '  %-6s %-31s %-14s %s\n' RESULT CHECK EXPECTED ACTUAL
http_passed=0

sample_order() {
    jq -cn --arg event_id "$1" --argjson amount "$2" '{
        eventId: $event_id,
        eventType: "ORDER_CREATED",
        userId: "user-42",
        timestamp: "2026-12-13T10:30:00Z",
        priority: "HIGH",
        payload: {orderId: "order-501", amountMinor: $amount, currency: "INR"}
    }'
}

expect_http() {
    local description=$1 expected=$2 method=$3 url=$4 payload=${5:-} actual
    local -a options=()
    stage="$method $description"
    if [[ "$method" == POST ]]; then
        options=(--header 'Content-Type: application/json' --data-binary "$payload")
    fi
    if ! actual=$(curl --silent --show-error --max-time 10 \
        "${options[@]}" --output "$response_file" --write-out '%{http_code}' "$url"); then
        printf '  Cannot reach %s. Check the Spring Boot process and port.\n' "$url" >&2
        exit 1
    fi

    local result=PASS expected_text=$expected actual_text=$actual
    if [[ "$actual" != "$expected" ]]; then
        result=FAIL
    elif [[ "$expected" == 2* ]]; then
        local expected_status=COMPLETED
        if [[ "$expected" == 202 ]]; then
            expected_status=PENDING
        fi
        expected_text="$expected $expected_status"
        actual_text="$actual $(jq -r '.status // "missing"' "$response_file" 2>/dev/null || echo 'invalid JSON')"
        if ! jq -e --arg id "$event_id" --arg status "$expected_status" '.eventId == $id and .status == $status' \
            "$response_file" >/dev/null 2>&1; then
            result=FAIL
        fi
    fi
    printf '  %-6s %-31s %-14s %s\n' "$result" "$stage" "$expected_text" "$actual_text"
    if [[ "$result" == FAIL ]]; then
        printf '  URL       %s\n  Request   %s\n  Response  %s\n' \
            "$url" "${payload:-<empty>}" "$(<"$response_file")" >&2
        printf '  Inspect EventController and EventAdmissionService for this ID.\n' >&2
        exit 1
    fi
    http_passed=$((http_passed + 1))
}

sample=$(sample_order "$event_id" 250000)
expect_http 'Unknown ID' 404 GET "$endpoint/$event_id"
expect_http 'New order' 202 POST "$endpoint" "$sample"
stage="RabbitMQ order delivery"
deadline=$((SECONDS + 30))
while true; do
    curl --silent --show-error --fail --max-time 5 "$endpoint/$event_id" --output "$response_file"
    status=$(jq -er '.status' "$response_file")
    if [[ "$status" == COMPLETED ]]; then
        break
    fi
    if (( SECONDS >= deadline )); then
        printf '  FAIL   Expected COMPLETED within 30s, got %s. Check eventflow.order.queue and consumer logs.\n' "$status" >&2
        exit 1
    fi
    sleep 0.25
done
expect_http 'Stored status' 200 GET "$endpoint/$event_id"
expect_http 'Identical retry' 200 POST "$endpoint" "$sample"
expect_http 'Changed amount (350000)' 409 POST "$endpoint" "$(sample_order "$event_id" 350000)"
expect_http 'Fractional amount (12.5)' 400 POST "$endpoint" "$(sample_order "$invalid_event_id" 12.5)"
expect_http 'Rejected ID absent' 404 GET "$endpoint/$invalid_event_id"

printf '\n  HTTP checks      %d passed\n' "$http_passed"
stage="PostgreSQL inbox"
printf '\nPostgreSQL inbox\n  A retry must preserve the original order. Invalid orders must be absent.\n'
rows=$("${compose[@]}" exec -T postgres psql -XAt -U eventflow -d eventflow \
    -v ON_ERROR_STOP=1 -v event_id="$event_id" -v invalid_event_id="$invalid_event_id" <<'SQL'
SELECT event_id, status, priority, payload ->> 'amountMinor',
       (SELECT count(*) FROM order_outcome o WHERE o.event_id = i.event_id)
FROM event_inbox i
WHERE event_id IN (:'event_id', :'invalid_event_id');
SQL
)

printf '  %-6s %-31s %-14s %s\n' RESULT CHECK EXPECTED ACTUAL
valid_count=0
invalid_count=0
stored_status=missing
stored_priority=missing
stored_amount=missing
outcomes=0
while IFS='|' read -r id status priority amount outcome_count; do
    if [[ "$id" == "$event_id" ]]; then
        valid_count=$((valid_count + 1))
        stored_status=$status
        stored_priority=$priority
        stored_amount=$amount
        outcomes=$outcome_count
    elif [[ "$id" == "$invalid_event_id" ]]; then
        invalid_count=$((invalid_count + 1))
    fi
done <<< "$rows"

database_failed=0
check_field() {
    local result=PASS
    if [[ "$2" != "$3" ]]; then
        result=FAIL
        database_failed=1
    fi
    printf '  %-6s %-31s %-14s %s\n' "$result" "$1" "$2" "$3"
}
check_field 'Rows for accepted ID' 1 "$valid_count"
check_field 'Rows for rejected ID' 0 "$invalid_count"
check_field 'Stored status' COMPLETED "$stored_status"
check_field 'Committed outcomes' 1 "$outcomes"
check_field 'Stored priority' HIGH "$stored_priority"
check_field 'Original amountMinor' 250000 "$stored_amount"
if (( database_failed )); then
    printf '  Inspect EventInboxRepository.admit() and the datasource.\n  Rows: %s\n' "${rows:-none}" >&2
    exit 1
fi
