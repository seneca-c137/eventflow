# Eventflow

**Durable, asynchronous order processing with priority scheduling and automatic recovery.**

Eventflow accepts `ORDER_CREATED` events over HTTP, stores them in PostgreSQL, and processes them through RabbitMQ workers. Producers receive a response after durable admission, while order processing continues in the background. Clients can then query the event's stored status.

The project explores how scheduling, worker concurrency, and recovery affect completed throughput and latency while preserving one committed outcome per event.

## Implemented features

### Event admission and duplicate protection

The API validates the event ID, event type, user, timestamp, and nested order payload. An order contains an order ID, a nonnegative integer amount in minor currency units, and a three-letter uppercase currency code. Fractional amounts are rejected, and amounts must fit in a Java `long`.

Before storage, Eventflow normalizes timestamps to UTC and defaults missing priority to `NORMAL`. It calculates a SHA-256 fingerprint from the normalized event content. PostgreSQL enforces a unique event ID, including when identical requests arrive concurrently.

| Request | Result |
| --- | --- |
| A valid event with a new ID | `202 Accepted`, with status `PENDING` |
| The same ID with equivalent normalized content | `200 OK`, with the current stored status |
| The same ID with different normalized content | `409 Conflict` |
| Invalid event fields or order payload | `400 Bad Request` |
| Status lookup for an existing ID | `200 OK`, with the event ID and stored status |
| Status lookup for an unknown ID | `404 Not Found` |

Admission is implemented by the [controller](src/main/java/com/eventflow/controller/EventController.java), [admission service](src/main/java/com/eventflow/ingestion/EventAdmissionService.java), and [inbox repository](src/main/java/com/eventflow/repository/EventInboxRepository.java).

### Priority and scheduled processing

Orders support `HIGH`, `NORMAL`, and `LOW` priority. An optional `availableAt` timestamp keeps an order in PostgreSQL until it becomes eligible for dispatch. Retry delays use a separate `next_attempt_at` timestamp.

The publisher selects an order only when it is `PENDING`, has no recorded publication, and both its scheduled time and retry delay have passed. Among eligible orders, it normally selects high priority first and older arrivals first within a priority.

An aging rule moves orders that have waited at least 300 seconds ahead of fresh orders during publisher selection. Aged orders are selected by their eligibility time. RabbitMQ still receives each order's original priority, so aging affects database selection rather than guaranteeing completion order across the entire pipeline.

| Setting | Current default |
| --- | --- |
| Publisher polling delay | 100 ms between completed passes |
| Maximum orders selected per pass | 100 |
| Maximum order publications awaiting confirmation per batch | 100 |
| Publisher confirmation timeout | 5 seconds |
| Aging threshold | 300 seconds |
| RabbitMQ priority values | `LOW = 0`, `NORMAL = 1`, `HIGH = 2` |
| RabbitMQ ready-message limit | 1,000 |
| Consumers / prefetch per consumer | 4 / 1 |

### Reliable dispatch through RabbitMQ

Committed inbox rows also serve as the publication backlog. The [publisher](src/main/java/com/eventflow/messaging/EventPublisher.java) sends the event ID and priority through `eventflow.exchange` using the `order.created` routing key. The order payload remains in PostgreSQL.

Messages are persistent, and the order queue is durable. The publisher sends a batch before collecting confirmations, allowing several publications to await the broker at once. A message is marked published only when the broker acknowledges it and it has not been returned as unroutable.

A rejected, returned, timed-out, or failed publication leaves its inbox row eligible for another pass. If RabbitMQ's ready-message limit is reached, the queue rejects further publications rather than dropping an existing order. PostgreSQL retains work awaiting publication.

The publication update also checks the stored failed-attempt count. This prevents a late confirmation from an earlier processing attempt from marking a newly scheduled retry as already published.

### Concurrent workers and transactional outcomes

The live application uses Spring AMQP consumers sharing `eventflow.order.queue`. Four consumers run by default, with prefetch set to one. Multiple consumers can process different orders concurrently, and completion order can differ from delivery order.

For each delivery, the [processor](src/main/java/com/eventflow/processor/EventProcessor.java) claims an eligible inbox row inside a transaction. The row update coordinates competing consumers. A delivery for an event that is already complete, terminally failed, or not yet eligible produces no new processing outcome.

The worker inserts an `order_outcome` row containing the event ID, order ID, amount, currency, and completion timestamp. It changes the inbox status to `COMPLETED` in the same transaction. A primary key on the outcome's event ID enforces one outcome row per event.

The consumer returns successfully only after the transaction commits, allowing automatic acknowledgement. If the transaction fails, the delivery remains eligible for broker redelivery. A repeated delivery after successful completion is skipped.

### Persisted retries and dead-letter handling

The default processing budget is **three attempts, including the first attempt**. Failed-attempt counts and retry eligibility are stored in PostgreSQL, so application restarts retain that recovery state.

A savepoint separates the outcome write from failure recovery. When outcome processing throws an exception, the processor rolls back partial outcome changes while retaining the claim lock. It then commits either a retry schedule or a terminal failure.

| Processing result | Stored action |
| --- | --- |
| Successful outcome | Mark `COMPLETED` and clear retry eligibility |
| Non-integrity processing exception with attempts remaining | Increment failed attempts, store the exception class as the reason, clear publication, and schedule a retry |
| Data integrity violation | Mark `DEAD_LETTERED` immediately |
| Processing failure on the final allowed attempt | Mark `DEAD_LETTERED` |

With the default budget, retry waits are approximately 5–6 seconds and 10–12 seconds. The backoff grows exponentially with up to 20% jitter and a 60-second cap when a larger attempt budget is configured.

A separate publisher pass sends terminal event IDs to `eventflow.order.dlq` and records confirmed publication. The inbox retains the payload, failed-attempt count, failure reason, and dead-letter timestamp. A crash between broker confirmation and recording that confirmation can repeat a notification; the event ID identifies the stored failure.

The [delivery repository](src/main/java/com/eventflow/repository/OrderDeliveryRepository.java) owns the scheduling, claim, outcome, and recovery queries. [Flyway migrations](src/main/resources/db/migration/) define the durable tables and constraints.

### Monitoring and implementation checks

Actuator and Micrometer expose metrics for Prometheus and Grafana.

| Area | Signals |
| --- | --- |
| Backlog | Ready orders and oldest ready age by priority |
| Recovery | Orders waiting to retry, dead-letter totals, and unpublished dead letters |
| Latency | HTTP request duration, broker confirmation time, and receipt-to-outcome time |
| Resources | CPU, heap, and garbage collection activity |

Database gauges refresh every 15 seconds by default and retain the last successful snapshot on failure. Order timing is recorded after commit but excludes commit duration.

Automated tests cover validation, duplicates, concurrent admission, publisher confirmations, delivery, retries, dead letters, and metrics.

### Performance and correctness goals

| Goal | How it will be evaluated |
| --- | --- |
| Completed throughput | Count orders with one committed outcome per second; report the arrival window and any drain period separately. Accepted HTTP requests alone do not establish processing throughput. |
| Tail latency | Report p50, p95, and p99 order latency alongside admission latency. Extend order timing through commit before claiming receipt-to-durable-completion measurements. |
| Outcome reconciliation | Match unique admitted event IDs to completed or dead-lettered records, report outstanding work, and check for missing or duplicate outcomes. |
| Worker scaling | Compare one worker with multiple workers while keeping workload, seed, queue settings, and database limits fixed. |
| Fair scheduling | Compare waiting time and oldest ready age across priorities, including sustained high-priority traffic. |
| Recovery | Verify retry limits, partial-write rollback, dead-letter publication, and eventual progress after dependency recovery. |
| Resource stability | Observe CPU, heap, garbage collection, and backlog during repeated and sustained runs. |

Numerical throughput and latency targets will be set against a reproducible baseline. These goals describe the evaluation plan rather than measured capacity or completed reliability experiments.

## Workflow and working procedure

### End-to-end architecture

```mermaid
flowchart LR
    API[REST API] --> DB[(PostgreSQL inbox)]
    DB --> P[Publisher]
    P --> Q[RabbitMQ]
    Q --> W[Workers]
    W -->|Outcome or retry| DB
    DB -->|Terminal failures via publisher| DLQ[Dead-letter queue]
```

### Run locally

Install **JDK 21**, **Git**, **Docker with Docker Compose**, and **curl**. The Maven wrapper is included, so a separate Maven installation is unnecessary. The commands below use Bash.

**1. Clone the repository and enter the project directory.** If you already have the project, open a terminal in the directory containing `pom.xml`.

```bash
git clone https://github.com/seneca-c137/eventflow.git
cd eventflow
```

**2. Start PostgreSQL and RabbitMQ.** Wait for both services to become healthy before starting the application.

```bash
docker compose -f infrastructure/compose.yaml up -d --wait postgres rabbitmq
```

**3. Configure the database and start Eventflow in the same terminal.** These credentials match the local Compose configuration.

```bash
export SPRING_DATASOURCE_URL=jdbc:postgresql://127.0.0.1:55432/eventflow
export SPRING_DATASOURCE_USERNAME=eventflow
export SPRING_DATASOURCE_PASSWORD=eventflow_local
./mvnw spring-boot:run
```

Flyway applies the database migrations during startup. Keep this terminal open; Eventflow serves requests on port `8080` and begins processing eligible orders already stored in the inbox.

**4. Check application health from a second terminal.**

```bash
curl -i http://localhost:8080/actuator/health
```

Expect HTTP `200` with `"status":"UP"`. Continue with the submit-order example below in this second terminal.

**5. Start monitoring when needed.**

```bash
docker compose -f infrastructure/compose.yaml up -d prometheus grafana
```

| Service | Local address | Purpose |
| --- | --- | --- |
| Application health | <http://localhost:8080/actuator/health> | Check application and dependency health |
| Application metrics | <http://localhost:8080/actuator/prometheus> | View metrics exported for Prometheus |
| RabbitMQ management | <http://localhost:15672> | Inspect queues; sign in with `eventflow` / `eventflow_local` |
| Prometheus | <http://localhost:9090> | Query collected metrics |
| Grafana | <http://localhost:3000> | Build and view dashboards |

In Grafana, add a Prometheus data source with URL `http://prometheus:9090`. Dashboards require configuration; starting the containers does not provision them.

**Stop the application** with `Ctrl+C` in its terminal. Then stop the local services from the project directory:

```bash
docker compose -f infrastructure/compose.yaml stop
```

The database and broker data remain in Docker volumes for the next run.

### Submit an order

With Eventflow running locally, submit an order using `POST /api/events`. The amount is expressed in integer minor currency units.

```bash
curl -i http://localhost:8080/api/events \
  -H 'Content-Type: application/json' \
  -d '{
    "eventId": "evt-1001",
    "eventType": "ORDER_CREATED",
    "userId": "user-101",
    "timestamp": "2026-12-29T10:00:00Z",
    "priority": "HIGH",
    "payload": {
      "orderId": "order-1001",
      "amountMinor": 250000,
      "currency": "INR"
    }
  }'
```

A new event returns `202 Accepted`:

```json
{"eventId":"evt-1001","status":"PENDING"}
```

Check its current status:

```bash
curl -i http://localhost:8080/api/events/evt-1001
```

After processing commits successfully, the response is:

```json
{"eventId":"evt-1001","status":"COMPLETED"}
```

### A successful order

1. **The producer submits an event.** For example, event `evt-1001` requests processing for order `order-1001`, with priority `HIGH`, amount `250000` in minor units, and currency `INR`.
2. **The API validates and normalizes it.** Required fields and the payload are checked, timestamps become UTC, and the normalized content receives a fingerprint.
3. **PostgreSQL admits the event.** A new inbox row is committed with status `PENDING`. The API returns `202 Accepted`; processing continues independently of that HTTP request.
4. **The publisher selects the event.** Once its scheduled time and any retry delay have passed, it competes with other eligible orders according to priority and aging.
5. **RabbitMQ receives the event ID.** The publisher checks broker confirmation and routing before recording publication. Workers can receive a message before that publication update completes.
6. **A worker claims the inbox row.** The processor checks eligibility again and holds the row lock while processing. Other consumers cannot independently commit another outcome for the same event.
7. **The outcome and completion status commit together.** The consumer then acknowledges the message. A subsequent `GET /api/events/evt-1001` returns `COMPLETED`.

### An order that succeeds after retry

1. A worker claims the event and encounters a processing exception while writing its outcome.
2. The processor rolls back partial outcome changes to its savepoint.
3. It records one failed attempt, returns the event to `PENDING`, clears its publication marker, and sets a future retry time.
4. That recovery transaction commits, and the current delivery is acknowledged. The database now owns the scheduled retry.
5. While the retry delay is active, publisher selection and worker claims both reject early processing.
6. Once due, the publisher sends the same event ID again. If the next attempt succeeds, the worker commits one outcome and marks the event `COMPLETED`.

### An order that reaches the dead-letter queue

1. Processing encounters a data integrity violation or uses its final allowed attempt without success.
2. The processor rolls back the partial outcome and commits `DEAD_LETTERED`, the updated failed-attempt count, failure reason, and failure timestamp.
3. The consumer acknowledges the original delivery after the failure state commits.
4. The dead-letter publisher finds the terminal row without a confirmed notification and sends its event ID to `eventflow.order.dlq`.
5. A successful broker confirmation is recorded in PostgreSQL. The status API continues to report `DEAD_LETTERED`; inspection and audited replay are future work.

### Event states

```mermaid
stateDiagram-v2
    [*] --> PENDING: Admission committed
    PENDING --> PROCESSING: Eligible row claimed
    PROCESSING --> COMPLETED: Outcome succeeds
    PROCESSING --> PENDING: Retry scheduled
    PROCESSING --> DEAD_LETTERED: Integrity failure or attempts exhausted
    COMPLETED --> [*]
    DEAD_LETTERED --> [*]
```

`PENDING` includes new orders, future scheduled orders, published orders waiting for a worker, and orders waiting for a retry. `PROCESSING` is the state used inside the worker transaction; normal status lookups can observe a direct change from `PENDING` to `COMPLETED` or `DEAD_LETTERED` because intermediate changes are uncommitted.

## Future feature goals

| Area | Planned work | Intended outcome |
| --- | --- | --- |
| Worker performance | Compare one worker and multiple workers using the same workload and seed. | Report completed throughput, p99 latency, and reconciled outcomes for each configuration. |
| Virtual threads | Compare platform and virtual threads under equal concurrency and database limits. | Identify workloads where virtual threads improve resource use or throughput. |
| Backpressure | Enforce admission limits across ready, scheduled, processing, and retrying orders. | Bound total outstanding work as well as broker queue depth. |
| Database efficiency | Evaluate batching, indexes, connection pool settings, and transaction costs. | Reduce measured database overhead while preserving atomic outcomes. |
| JVM efficiency | Profile allocation, garbage collection, and lock contention. | Explain bottlenecks using repeatable measurements. |
| Recovery operations | Add authorized dead-letter inspection and audited replay. | Allow failed orders to be investigated and recovered with an audit trail. |
| Observability | Expand worker and database signals, version dashboards, and measure latency through commit. | Make queueing, processing, and persistence delays easier to distinguish. |
| Reliability | Run restart, dependency-failure, and endurance experiments. | Reconcile every admitted event with a terminal outcome or an explicitly reported backlog. |
| Optional integrations | Explore Redis caching and Kafka publication after the core baseline. | Evaluate their benefit against measured application needs. |
