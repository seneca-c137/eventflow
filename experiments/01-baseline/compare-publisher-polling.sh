#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."
compose=(docker compose -f infrastructure/compose.yaml)
scenario=experiments/01-baseline/orders.js
app_pid=
port=${PORT:-18080}
rate=${RATE:-20}
vus=${VUS:-100}
duration=${DURATION:-60s}
pairs=${PAIRS:-3}
workers=${WORKERS:-4}
fixed_poll=${POLL_MS:-}

if [[ ! "$workers" =~ ^[1-9][0-9]*$ ]]; then
    printf 'WORKERS must be a positive integer.\n' >&2
    exit 2
fi
if [[ -n "$fixed_poll" && ! "$fixed_poll" =~ ^[1-9][0-9]*$ ]]; then
    printf 'POLL_MS must be a positive integer.\n' >&2
    exit 2
fi

stop_app() {
    if [[ -n "$app_pid" ]]; then
        kill "$app_pid" 2>/dev/null || true
        wait "$app_pid" 2>/dev/null || true
        app_pid=
    fi
}
trap stop_app EXIT

for command_name in docker curl k6 jq java; do
    command -v "$command_name" >/dev/null || {
        printf 'Required command is missing: %s\n' "$command_name" >&2
        exit 1
    }
done

# Use the dedicated local Compose services. Keep other clients idle during measurement.
if ! running_services=$("${compose[@]}" ps --status running --services); then
    printf 'Cannot access Docker Compose. Run from a shell with access to the Docker daemon.\n' >&2
    exit 1
fi
for service in postgres rabbitmq; do
    if ! grep -Fxq "$service" <<< "$running_services"; then
        printf 'Start PostgreSQL and RabbitMQ before benchmarking. Missing service: %s\n' "$service" >&2
        exit 1
    fi
done
base_url="http://127.0.0.1:$port"
if curl --silent --max-time 2 "$base_url" >/dev/null; then
    printf 'Port %s is already serving HTTP. Choose another PORT.\n' "$port" >&2
    exit 1
fi

./mvnw --batch-mode --no-transfer-progress -DskipTests package
jar=$(find target -maxdepth 1 -name 'eventflow-*.jar' -print)
test -f "$jar"
out="performance/$(date +%F)/publisher-polling-$(date +%s)-$$"
mkdir -p "$out"
printf 'run_id,poll_ms,workers,accepted,completed,elapsed_s,completed_per_s,p95_ms,p99_ms,app_cpu_s,avg_app_cpu_pct,pg_commits,pg_rollbacks,pg_blks_read,pg_blks_hit,pg_tup_returned,pg_tup_inserted,pg_tup_updated\n' > "$out/summary.csv"

psql_local() {
    "${compose[@]}" exec -T postgres psql -XAt -v ON_ERROR_STOP=1 -U eventflow -d eventflow "$@"
}

db_stats() {
    psql_local -c "SELECT xact_commit, xact_rollback, blks_read, blks_hit, tup_returned, tup_inserted, tup_updated FROM pg_stat_database WHERE datname = current_database()"
}

# Fields 14 and 15 in /proc/PID/stat are user and system CPU ticks.
cpu_ticks() {
    local stat
    read -r stat < "/proc/$app_pid/stat"
    awk '{print $12 + $13}' <<< "${stat##*) }"
}

load_orders() {
    local run_id=$1 length=$2
    if ! k6 run --no-usage-report -e BASE_URL="$base_url" -e RUN_ID="$run_id" \
        -e RATE="$rate" -e VUS="$vus" -e DURATION="$length" -e RECORD_ACCEPTED_IDS=true \
        --out "json=$out/$run_id.jsonl" "$scenario" > "$out/$run_id.log" 2>&1; then
        printf 'k6 failed for %s. See %s\n' "$run_id" "$out/$run_id.log" >&2
        if [[ -s "$out/$run_id.jsonl" ]] && reconcile "$run_id"; then
            printf 'Accepted orders reconciled despite the k6 failure. This trial was excluded.\n' >&2
        fi
        return 1
    fi
}

reconcile() {
    local run_id=$1
    jq -r 'select(.type == "Point" and .metric == "accepted_orders") | .data.tags.event_id' \
        "$out/$run_id.jsonl" | LC_ALL=C sort > "$out/$run_id.accepted" || return 1
    test -s "$out/$run_id.accepted" || return 1
    psql_local -v run_id="$run_id" <<'SQL' | LC_ALL=C sort > "$out/$run_id.committed" || return 1
SELECT i.event_id
FROM event_inbox i LEFT JOIN order_outcome o USING (event_id)
WHERE starts_with(i.event_id, :'run_id' || '-')
GROUP BY i.event_id, i.status
HAVING i.status = 'COMPLETED' AND count(o.event_id) = 1;
SQL
    diff -u "$out/$run_id.accepted" "$out/$run_id.committed" || return 1
    # Check for extra admissions as well, including rows with no outcome.
    psql_local -v run_id="$run_id" <<'SQL' | LC_ALL=C sort > "$out/$run_id.admitted" || return 1
SELECT event_id FROM event_inbox WHERE starts_with(event_id, :'run_id' || '-');
SQL
    diff -u "$out/$run_id.accepted" "$out/$run_id.admitted"
}

trial() {
    local poll=$1 run_id=$2
    printf 'Running %s with %s workers and %s ms publication delay\n' "$run_id" "$workers" "$poll"
    SPRING_DATASOURCE_URL=jdbc:postgresql://127.0.0.1:55432/eventflow \
    SPRING_DATASOURCE_USERNAME=eventflow SPRING_DATASOURCE_PASSWORD=eventflow_local \
    SPRING_RABBITMQ_HOST=127.0.0.1 SPRING_RABBITMQ_PORT=5672 \
    SPRING_RABBITMQ_USERNAME=eventflow SPRING_RABBITMQ_PASSWORD=eventflow_local \
    java -jar "$jar" --server.port="$port" --eventflow.messaging.enabled=true \
        --eventflow.messaging.poll-ms="$poll" --spring.rabbitmq.listener.simple.concurrency="$workers" \
        --spring.rabbitmq.listener.simple.prefetch=1 > "$out/$run_id.app.log" 2>&1 &
    app_pid=$!

    local deadline=$((SECONDS + 90))
    until curl -fsS --max-time 2 "$base_url/actuator/health" 2>/dev/null | jq -e '.status == "UP"' >/dev/null; do
        if ! kill -0 "$app_pid" 2>/dev/null || (( SECONDS >= deadline )); then
            printf 'Application startup failed. See %s\n' "$out/$run_id.app.log" >&2
            return 1
        fi
        sleep 1
    done

    load_orders "warmup-$run_id" 15s
    reconcile "warmup-$run_id"
    local before after cpu_before cpu_after start end count percentiles
    sleep 1.1
    before=$(db_stats)
    cpu_before=$(cpu_ticks)
    start=$(date +%s%N)
    load_orders "$run_id" "$duration"
    end=$(date +%s%N)
    cpu_after=$(cpu_ticks)
    sleep 1.1
    after=$(db_stats)
    reconcile "$run_id"

    count=$(wc -l < "$out/$run_id.accepted")
    percentiles=$(jq -rs '
        map(select(.type == "Point" and .metric == "observed_completion_ms") | .data.value)
        | sort | length as $n
        | if $n == 0 then error("No completion measurements") else
          [.[($n * 0.95 | ceil) - 1], .[($n * 0.99 | ceil) - 1]] | @csv end
    ' "$out/$run_id.jsonl")
    printf '%s,%s,%s,%s,%s,' "$run_id" "$poll" "$workers" "$count" "$count" >> "$out/summary.csv"
    awk -v start="$start" -v end="$end" -v count="$count" -v percentiles="$percentiles" \
        -v ticks="$((cpu_after - cpu_before))" -v hz="$(getconf CLK_TCK)" '
        BEGIN {
            elapsed = (end - start) / 1e9
            cpu = ticks / hz
            printf "%.3f,%.3f,%s,%.3f,%.2f", elapsed, count / elapsed, percentiles, cpu, 100 * cpu / elapsed
        }
    ' >> "$out/summary.csv"
    printf '%s\n%s\n' "$before" "$after" | awk -F'|' '
        NR == 1 { for (i = 1; i <= NF; i++) before[i] = $i; next }
        { for (i = 1; i <= NF; i++) printf ",%.0f", $i - before[i]; print "" }
    ' >> "$out/summary.csv"
    stop_app
}

printf 'Saving runs under %s\n' "$out"
printf 'Workload: %s orders/s, %s preallocated VUs, %s per trial\n' "$rate" "$vus" "$duration"
for ((pair=1; pair<=pairs; pair++)); do
    intervals=(500 100)
    if [[ -n "$fixed_poll" ]]; then
        intervals=("$fixed_poll")
    elif (( pair % 2 == 0 )); then
        intervals=(100 500)
    fi
    for poll in "${intervals[@]}"; do
        trial "$poll" "poll-$(basename "$out")-$pair-$poll"
    done
done
cat "$out/summary.csv"
