# Engineering Decisions

## 1. Root Cause Analysis

The original webhook ingestion service experienced performance and reliability issues under concurrent traffic.

### Event Loop Blocking

The original asynchronous ingestion endpoint directly executed CPU-intensive PII redaction and fingerprint generation. The repeated SHA-256 hashing operations blocked the event loop, reducing its ability to respond to concurrent requests and health checks.

### Database Concurrency

The original implementation created separate SQLite connections for individual database operations. Concurrent writes caused database contention and `sqlite3.OperationalError: database is locked` errors.

### Idempotency and Downstream Delivery

The original implementation did not enforce the supplied idempotency key through a database-level unique constraint. Concurrent duplicate requests could therefore create duplicate records and downstream deliveries.

Downstream HTTP requests were also performed within the ingestion request lifecycle, increasing response latency. Transient downstream failures were not handled through a retry mechanism.

## 2. Concurrency and Processing Architecture

The refactored implementation separates webhook ingestion, CPU-intensive processing, and downstream delivery.

- The ingestion endpoint validates the request and atomically reserves its idempotency key.
- Newly accepted events are placed into an asynchronous processing queue.
- The endpoint returns HTTP 202 without waiting for CPU processing or downstream delivery.
- A ProcessPoolExecutor executes CPU-intensive redaction and fingerprint generation outside the main event loop.
- A separate delivery queue allows downstream HTTP operations to execute concurrently.
- A shared HTTPX AsyncClient provides connection reuse.
- Transient HTTP 503 responses are retried using exponential backoff.

### Why ProcessPoolExecutor?

ProcessPoolExecutor provides process-level isolation for CPU-intensive Python operations and avoids relying on threads for CPU-bound workloads affected by the Global Interpreter Lock.

`asyncio.to_thread()` is more suitable for blocking I/O operations but does not provide the same CPU isolation.

FastAPI BackgroundTasks alone would not provide explicit CPU isolation, durable processing, or sufficient control over concurrent downstream delivery.

The final configuration uses one CPU worker and eight asynchronous delivery workers.

## 3. Idempotency and Database Management

SQLite remains the only database used by the application.

The refactored database implementation uses:

- A shared asynchronous SQLite connection per application process.
- Write-Ahead Logging (WAL).
- A 10-second busy timeout.
- Autocommit mode.
- A UNIQUE constraint on the idempotency key.
- Atomic INSERT operations using ON CONFLICT DO NOTHING RETURNING.

When multiple requests with the same idempotency key arrive simultaneously, SQLite allows only one reservation to succeed. Only that successful reservation is queued for processing.

This avoids the race condition associated with checking whether an event exists before inserting it.

Event processing status is tracked using pending, processing, delivered, and failed states.

The implementation assumes a newly initialized database. Migration of an existing legacy schema is not implemented.

## 4. Failure Scenarios and Scalability

### Downstream Unavailable for 60 Seconds

The current implementation retries explicit HTTP 503 responses using bounded exponential backoff.

However, the retry window does not cover a continuous 60-second outage. Connection failures and exhausted retries can result in events being marked as failed.

A production implementation should use a persistent SQLite outbox, scheduled retry timestamps, bounded exponential backoff with jitter, and a recovery worker.

### Process Crash After Acknowledgement

The idempotency reservation is persisted before HTTP 202 is returned. However, the processing queue currently exists in memory.

If the process crashes shortly after acknowledgement, queued payloads may be lost while their idempotency reservations remain in SQLite.

To address this limitation, the payload and processing state should be persisted atomically before acknowledgement. A recovery worker should resume unfinished events after restart.

Exactly-once downstream delivery across ambiguous network failures would additionally require downstream idempotency support.

### Multiple Uvicorn Workers

With four Uvicorn workers, each process would have its own SQLite connection, processing queue, process pool, and HTTP client.

The SQLite UNIQUE constraint would continue to protect against duplicate reservations across processes sharing the same database.

However, increased write contention, duplicated worker resources, and process-local queues could introduce scalability and recovery challenges.

A production implementation should coordinate processing through persistent database-backed job claims and worker leases.

The current implementation was primarily tested using a single Uvicorn worker.

## 5. Performance Testing and Results

The original benchmark was preserved throughout development.

Testing was performed using Python 3.12.8 on Windows and a Linux Docker environment.

Independent diagnostic results from the restored implementation:

| Metric | Result |
|---|---|
| Accepted requests | 60/60 |
| Ingestion p95 | 97.68 ms |
| Unique downstream events | 30 |
| Total downstream accepted | 30 |
| Database records | 30 |
| Delivered records | 30 |
| Detected PII leaks | 0 |
| Delivery wait | 3.05 seconds |
| Maximum health latency | 61.15 ms |

The final official Windows benchmark measured a maximum health latency of 57.3 ms against the required threshold of 50 ms.

Consequently, the official automated benchmark remains unsuccessful.

Additional experiments included process pool initialization, worker configuration adjustments, separate processing and delivery queues, SQLite operation optimization, database batching, and Linux-based testing.

Database batching did not produce a meaningful improvement and was reverted to preserve the simpler implementation.

Extended diagnostic testing showed that the largest health latency occurred during the initial concurrent request burst. Subsequent health requests generally completed within a few milliseconds.

The precise source of the remaining initial latency has not been conclusively isolated.

## 6. Conclusion

The refactoring substantially improves concurrency, ingestion responsiveness, database consistency, and downstream delivery reliability.

Independent tests demonstrate successful duplicate prevention, PII redaction, and delivery of all unique events under the tested workload.

The remaining health latency requirement, persistent crash recovery, and extended downstream outage handling require further improvements.

No benchmark thresholds or fingerprint processing workloads were reduced to obtain these results.