# Eventflow

![Java 21](https://img.shields.io/badge/Java-21-orange)
![Spring Boot 4.2](https://img.shields.io/badge/Spring%20Boot-4.2-green)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-blue)
![RabbitMQ 4.4](https://img.shields.io/badge/RabbitMQ-4.4-orange)
[![CI](https://github.com/seneca-c137/eventflow/actions/workflows/ci.yml/badge.svg)](https://github.com/seneca-c137/eventflow/actions/workflows/ci.yml)

Eventflow is a Java 21 engine for asynchronous order processing. Submit an `ORDER_CREATED` event over HTTP, receive a durable receipt, and check its status while workers process the order. The project explores how priority scheduling and worker concurrency affect latency, throughput, and recovery from duplicate deliveries.

## System architecture

```mermaid
flowchart LR
    API[REST API] --> I[(PostgreSQL)]
    I -->|Eligible orders| P[Publisher]
    P -->|ID and priority| Q[RabbitMQ priority queue]
    Q --> W[Workers]
    W -->|Commit outcome and status| I
```

1. **Accept.** The API validates the request, normalizes its fields, and stores a SHA-256 fingerprint with the event ID. A retry with equivalent content returns the stored status.
2. **Dispatch.** The publisher selects eligible inbox rows and sends their IDs and priorities to RabbitMQ. It marks a row as published after the broker confirms routing. Unconfirmed rows remain eligible for another pass.
3. **Process.** A worker claims the order, writes the outcome, and marks it complete in one PostgreSQL transaction. A redelivery after commit skips the completed order. Clients can see the status go directly from `PENDING` to `COMPLETED`.

## Run locally

Install Git, JDK 21, and Docker with Compose. The Maven wrapper is included.

```bash
git clone https://github.com/seneca-c137/eventflow.git
cd eventflow
docker compose -f infrastructure/compose.yaml up -d --wait

export SPRING_DATASOURCE_URL=jdbc:postgresql://127.0.0.1:55432/eventflow
export SPRING_DATASOURCE_USERNAME=eventflow
export SPRING_DATASOURCE_PASSWORD=eventflow_local
./mvnw spring-boot:run
```

Flyway applies the [database migrations](src/main/resources/db/migration/) on startup. **Starting the app also processes eligible orders left in the local inbox from earlier runs.**

## Submit an order

In a second terminal, send a high-priority order. The amount is an integer in the currency's minor units.

```bash
curl -i http://localhost:8080/api/events \
  -H 'Content-Type: application/json' \
  -d '{
    "eventId": "evt-1001",
    "eventType": "ORDER_CREATED",
    "userId": "user-101",
    "timestamp": "2026-12-15T10:00:00Z",
    "priority": "HIGH",
    "payload": {
      "orderId": "order-1001",
      "amountMinor": 250000,
      "currency": "INR"
    }
  }'
```

A new submission returns `202 Accepted` with `{"eventId":"evt-1001","status":"PENDING"}`. Check the stored status with the same ID.

```bash
curl -i http://localhost:8080/api/events/evt-1001
```

After the worker commits, the response is `{"eventId":"evt-1001","status":"COMPLETED"}`.

| Try this | Expected HTTP response |
| --- | --- |
| Repeat the original POST | `200` with the current status |
| Change the amount and reuse the same ID | `409 Conflict` |
| Submit a negative or fractional amount | `400 Bad Request` |
| Look up an unknown ID | `404 Not Found` |

## Priority and worker settings

```mermaid
flowchart LR
    I[("Ready orders<br/>PostgreSQL")] --> P["Publisher<br/>Overdue first"]
    P --> E["Direct exchange<br/>eventflow.exchange"]
    E -->|order.created| Q["Priority queue<br/>HIGH 2 · NORMAL 1 · LOW 0"]
    Q --> W["4 workers<br/>Prefetch 1"]
```

The four workers share one durable queue. Each delivery goes to one worker, with one unacknowledged message per consumer by default. If the queue is full, RabbitMQ rejects the publication and the inbox row stays eligible for a later poll.

### Priority queue example

Suppose three messages are waiting before a worker becomes available. The queue can deliver the most recent arrival first.

| Arrival | Event ID | Priority | Delivery order |
| --- | --- | --- | --- |
| 1 | `evt-101` | LOW (0) | 3 |
| 2 | `evt-102` | NORMAL (1) | 2 |
| 3 | `evt-103` | HIGH (2) | 1 |

The publisher selects `HIGH`, then `NORMAL`, then `LOW` orders, with older arrivals first within a priority. Omitted priority defaults to `NORMAL`. Set `availableAt` to a future timestamp to delay eligibility.

**Aging protects waiting orders.** After five minutes of eligibility, an unpublished order moves ahead of fresh arrivals. Overdue orders are selected oldest eligible first. RabbitMQ receives the original priority. Workers can finish in a different order when processing concurrently.

| Setting | Default |
| --- | --- |
| Consumers / prefetch per consumer | 4 / 1 |
| Delay between publisher passes | 100 ms |
| Maximum orders per pass | 100 |
| Aging threshold | 300 seconds |
| RabbitMQ priority values | LOW 0, NORMAL 1, HIGH 2 |
| RabbitMQ ready message limit | 1,000 |

Inspect the [queue declaration](src/main/java/com/eventflow/config/RabbitMQConfig.java) and [dispatch query](src/main/java/com/eventflow/repository/OrderDeliveryRepository.java) for details.

## Monitoring

Micrometer exposes [application metrics](http://localhost:8080/actuator/prometheus) through Spring Boot Actuator. [Prometheus](infrastructure/prometheus/prometheus.yml) scrapes Eventflow every 15 seconds.

1. Check [application health](http://localhost:8080/actuator/health) and confirm the `eventflow` target is **UP** in [Prometheus](http://localhost:9090/targets).
2. Open [Grafana](http://localhost:3000) and add a Prometheus data source using `http://prometheus:9090` on the Compose network.
3. Run `up{job="eventflow"}` in Explore. A value of `1` indicates a successful scrape. For a JVM heap time series, use the query below and set the unit to **Bytes (IEC)**.

```promql
sum(jvm_memory_used_bytes{job="eventflow", area="heap"})
```

Use [RabbitMQ management](http://localhost:15672/) to inspect ready and unacknowledged messages on `eventflow.order.queue`. Local service settings are in [Compose](infrastructure/compose.yaml).

## Testing and performance experiments

Use a dedicated test database and broker for integration tests. Set the datasource variables in the test terminal and stop any app instance sharing those services.

```bash
./mvnw test
EVENTFLOW_TEST_RABBITMQ=true ./mvnw verify
```

The [GitHub Actions workflow](.github/workflows/ci.yml) runs verification on pushes and pull requests to `main`. For focused checks, run the worker script with JDK 21 or the API script with the application running, Docker Compose, curl, and jq.

```bash
bash scripts/smoke-test-events.sh workers
bash scripts/smoke-test-events.sh api
```

The [baseline experiments](experiments/01-baseline/) include a standalone Java queue benchmark and a k6 order workload. For a single-consumer control, start Eventflow with `SPRING_RABBITMQ_LISTENER_SIMPLE_CONCURRENCY=1`. Compare it with the four-consumer default using the same workload, seed, and polling intervals. Report completed orders per second and p95/p99 completion latency. After draining the backlog, reconcile each accepted ID with its committed outcome.

## Roadmap

| Phase | Focus | Status |
| --- | --- | --- |
| 1–2 | Durable admission, idempotency, RabbitMQ delivery, priority scheduling and aging | Implemented |
| 3 | Concurrent workers, JVM monitoring, throughput, latency and priority backlog panels | In progress |
| 4–6 | Virtual threads, lock contention and backpressure | Planned |
| 7–10 | Memory allocation, garbage collection, batching and database tuning | Planned |
| 11–12 | Optional Redis caching and Kafka publication | Planned |
| 13–14 | Bounded retries, dead-letter handling, audited replay and endurance testing | Planned |
