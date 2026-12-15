# Eventflow

Eventflow is a Java 21 event-processing engine and performance study. The API stores `ORDER_CREATED` events in PostgreSQL. A publisher sends eligible event IDs to RabbitMQ, and consumers record one outcome per ID. The original in-memory queue and worker pool serve as a separate comparison.

## Run locally

From the project root, use JDK 21 and Docker Compose.

```bash
docker compose -f infrastructure/compose.yaml up -d --wait
export SPRING_DATASOURCE_URL=jdbc:postgresql://127.0.0.1:55432/eventflow
export SPRING_DATASOURCE_USERNAME=eventflow
export SPRING_DATASOURCE_PASSWORD=eventflow_local
./mvnw spring-boot:run
```

On startup, Flyway adds publication tracking and the `order_outcome` table. **Existing eligible PENDING orders will be processed.** The publisher waits 100 ms after each inbox poll, sends up to 100 IDs per pass, and marks each publication after RabbitMQ confirms routing. A failed publication stays eligible for the next pass.

Open [RabbitMQ management](http://127.0.0.1:15672/) with the local Compose credentials above. Look for the durable direct exchange `eventflow.exchange`, routing key `order.created`, and durable queue `eventflow.order.queue`. The queue rejects new publications at 1,000 ready messages. The inbox can continue to grow while delivery is blocked.

Four consumers share the queue with prefetch 1. Set `SPRING_RABBITMQ_LISTENER_SIMPLE_CONCURRENCY=1` for the single-worker control. The claim and completion share one transaction, so status polling can go directly from `PENDING` to `COMPLETED`. A redelivery after commit skips the completed row.

Run `bash scripts/smoke-test-events.sh api` in another terminal to check submission, status, duplicates, conflicts, and one committed outcome. Use `bash scripts/smoke-test-events.sh workers` for the standalone Java FIFO tests.

## Objectives

1. Accept valid events with `POST /api/events` and expose their status through `GET /api/events/{id}`. Reject invalid input and return `409` when an existing event ID is reused with different content.
2. Process orders through a bounded RabbitMQ queue with configurable consumers. Verify that identical concurrent submissions produce exactly one committed outcome.
3. Establish a reproducible baseline. Compare several workers against one worker using the same executor, workload, and seed. Report completed events per second, p99 end-to-end latency, and how accepted event IDs reconcile with outcomes.
4. Add priority scheduling, retries, dead-letter handling, and Grafana visibility in later phases.

## Repository structure

| Path | Purpose |
| --- | --- |
| [`src/main/java/com/eventflow/`](src/main/java/com/eventflow/) | Spring Boot entry point. Add HTTP, ingestion, queue, worker, and persistence packages as each component takes shape. |
| [`src/main/resources/`](src/main/resources/) | Application configuration. Add Flyway migrations under `db/migration/`. |
| [`src/test/java/com/eventflow/`](src/test/java/com/eventflow/) | JUnit tests in the matching application packages. |
| [`.github/workflows/ci.yml`](.github/workflows/ci.yml) | Maven build and test check for GitHub. |

Local services live in [compose.yaml](infrastructure/compose.yaml). Raw benchmark measurements are in [performance/](performance/). The [Phase 1 experiments](experiments/01-baseline/) contain the Java and k6 workloads.

## Development and GitHub workflow

Use JDK 21 and a local PostgreSQL database. Set `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, and `SPRING_DATASOURCE_PASSWORD` for your database. Run `./mvnw verify` to build and test, or `./mvnw spring-boot:run` to start the application. Use `mvnw.cmd` on Windows.

Use `eventflow` as the repository name and `main` as the default branch. Develop on short-lived branches and merge through pull requests. Use Phase 1 as the first milestone, with issues for schema and local PostgreSQL, event admission and status, worker execution, and baseline measurement. Once CI has reported its first result, configure the `Build and test` check as required on `main` and enable squash merging.
