# Part 3: Prompt Preparation

## Selected PR: #217 — Add Lightweight Batching Interface to AIOKafkaProducer

**Repository:** https://github.com/aio-libs/aiokafka  
**PR:** https://github.com/aio-libs/aiokafka/pull/217

---

## 3.1.1 — Repository Context

`aiokafka` is an open-source Python library that provides an asyncio-compatible client for Apache Kafka. Kafka itself is a distributed event streaming platform used by companies to handle massive volumes of messages between services — think of it as a high-throughput, fault-tolerant message bus. What makes `aiokafka` special is that it exposes this functionality through Python's native `async`/`await` syntax, meaning it slots naturally into async web frameworks (like aiohttp or FastAPI) without blocking the event loop.

The intended users are backend Python engineers building data pipelines, event-driven microservices, or real-time processing systems who need to produce or consume Kafka messages without sacrificing the concurrency advantages of asyncio. Without a library like this, they would have to run synchronous Kafka clients in thread pools — an awkward and error-prone workaround.

The problem domain sits at the intersection of distributed systems and concurrent programming. Kafka's protocol is inherently batched: records are grouped into batches before being sent over the wire for efficiency. `aiokafka` wraps this with a clean Python API and handles the asyncio integration details — connection management, backpressure, error propagation, and protocol encoding — so that application developers don't have to understand Kafka's binary wire format.

The codebase is structured around two main user-facing classes: `AIOKafkaProducer` and `AIOKafkaConsumer`. Internally, the producer relies on a `MessageAccumulator` to buffer records before flushing them to brokers, and a network client layer (`AIOKafkaClient`, `AIOKafkaConnection`) that manages TCP connections to the Kafka cluster. All of this is built using Python's `asyncio` primitives — coroutines, tasks, locks, and events — rather than threads.

---

## 3.1.2 — Pull Request Description

Before this PR, `AIOKafkaProducer` offered only one way to send messages: call `send()` or `send_and_wait()` for each individual record and let the producer's internal accumulator decide when to flush a batch to the broker. This is convenient for most use cases but removes all control from the caller about batch boundaries, timing, and partition assignment for bulk operations.

PR #217 introduces a new, lower-level batching interface. Two new methods are added to `AIOKafkaProducer`:

- `create_batch(topic, partition)` — Creates and returns a `BatchBuilder` object scoped to a specific topic-partition.
- `send_batch(batch, topic, partition, timeout)` — Submits a completed `BatchBuilder` to the accumulator for delivery to the broker.

The `BatchBuilder` exposes an `append(key, value, timestamp)` method. When the internal buffer is full, `append()` returns `None` rather than raising an exception, signalling the caller to send the current batch and begin a new one.

**Previous behavior:** Callers appended individual records via `producer.send(topic, value)` and the library invisibly batched them internally based on `batch_size` and `linger_ms` config parameters.

**New behavior:** Callers can take explicit control — building a batch record by record, deciding when it's "full enough," and submitting it as an atomic unit. This is useful for producers that want to ensure all messages in a logical group go to the same partition in a single Kafka batch, or that need predictable memory footprints for backpressure management.

The change is fully backwards-compatible: the existing `send()` / `send_and_wait()` API is untouched.

---

## 3.1.3 — Acceptance Criteria

The following criteria define a successful implementation of PR #217:

✓ **When `producer.create_batch(topic, partition)` is called, the system should return a `BatchBuilder` instance associated with the given topic and partition without initiating any network I/O.**

✓ **When `batch.append(key, value, timestamp)` is called and the batch has available buffer space, the system should return a `Future`-like object (or equivalent) representing the record's delivery, and the batch's internal record count should increment by one.**

✓ **When `batch.append(key, value, timestamp)` is called and the batch buffer is already at capacity, the system should return `None` without raising an exception, signalling the caller that the batch must be sent before appending further records.**

✓ **When `producer.send_batch(batch, topic, partition, timeout)` is called with a fully built batch, the system should submit the batch to the `MessageAccumulator` and eventually deliver it to the Kafka broker, with delivery futures resolving upon broker acknowledgement.**

✓ **When `producer.send_batch()` is called and the broker does not acknowledge within the specified `timeout` period, the system should raise a `KafkaTimeoutError` consistent with the error behaviour of `send_and_wait()`.**

✓ **When the full batch-produce cycle is executed (create batch → append records until full → send → repeat), the system should successfully deliver all records to the correct partition, verifiable by a consumer reading from that partition.**

✓ **The implementation should handle the case where `send_batch()` is called on a batch that has zero records appended, either by raising a descriptive error or silently completing — and this behaviour should be documented and tested.**

---

## 3.1.4 — Edge Cases

The following scenarios should be specifically considered during implementation and testing:

**Edge Case 1 — Batch sent immediately after creation (empty batch)**
If a caller calls `create_batch()` and then immediately calls `send_batch()` without appending any records, the behaviour is undefined in the PR description. The implementation must decide: raise a `ValueError` with a clear message, or silently succeed (no-op). Either choice is valid but must be explicitly tested, documented, and consistent — an unchecked empty batch could result in a malformed Kafka request.

**Edge Case 2 — Concurrent `send_batch()` calls on separate batches targeting the same partition**
Two coroutines may simultaneously call `send_batch()` with different batches for the same topic-partition. Since `MessageAccumulator` is shared state, this requires the addition path to be coroutine-safe. The implementation must verify — via tests with `asyncio.gather()` — that both batches are delivered without data loss or accumulator corruption, and that ordering is deterministic (first-called first-queued).

**Edge Case 3 — Producer stopped mid-batch**
If `producer.stop()` is called while a `send_batch()` is awaiting broker acknowledgement (e.g., the broker is slow), the outstanding delivery futures should either resolve with a `ProducerClosed` error or be cancelled cleanly. The caller must not hang indefinitely. This mirrors the behaviour of `send_and_wait()` under shutdown, and the same shutdown pathway in the producer should cover both code paths.

**Edge Case 4 — `timeout=0` passed to `send_batch()`**
Passing a zero timeout is a degenerate case. The implementation should raise `KafkaTimeoutError` immediately if the batch cannot be queued without waiting, rather than blocking or silently discarding the batch.

---

## 3.1.5 — Initial Prompt

---

**Context:**

You are working on `aiokafka` — a Python asyncio client for Apache Kafka (https://github.com/aio-libs/aiokafka). The library provides `AIOKafkaProducer` and `AIOKafkaConsumer` classes. Internally, the producer uses a `MessageAccumulator` (`aiokafka/producer/message_accumulator.py`) to buffer records before flushing them to Kafka brokers. The `AIOKafkaProducer` class lives in `aiokafka/producer/producer.py`.

Currently, `AIOKafkaProducer` only supports sending individual records via `send(topic, value, ...)` or `send_and_wait(topic, value, ...)`. The library handles batching transparently based on `batch_size` and `linger_ms` config parameters. There is no way for the caller to control batch boundaries or build batches manually.

---

**Task:**

Implement the lightweight batching interface described in GitHub PR #217. Specifically:

1. **Create a `BatchBuilder` class** (can live in `message_accumulator.py` or a new file). It must:
   - Be initialized with `max_batch_size` (bytes) and a reference to the record format encoder.
   - Expose `append(key, value, timestamp)` → returns a `Future` if space is available, or `None` if the batch buffer is full.
   - Expose `size()` → returns the current byte size of the batch.
   - Internally encode records in Kafka's wire format (reuse existing `LegacyRecordBatchBuilder` or `DefaultRecordBatchBuilder` as appropriate for the configured Kafka version).

2. **Add `create_batch(topic, partition)` to `AIOKafkaProducer`**:
   - Returns a `BatchBuilder` scoped to the given topic-partition.
   - Does not initiate any network I/O.
   - Should respect the producer's configured `max_batch_size` and `compression_type`.

3. **Add `send_batch(batch, topic, partition, timeout)` to `AIOKafkaProducer`**:
   - Accepts a `BatchBuilder` that has been populated by the caller.
   - Submits it to `MessageAccumulator` via a new `add_batch()` method (implement this on the accumulator).
   - Awaits broker acknowledgement up to `timeout` seconds; raises `KafkaTimeoutError` if exceeded.
   - Is a coroutine (`async def`).

---

**Acceptance criteria to satisfy:**
- `append()` returns `None` (not an exception) when the batch is full.
- `send_batch()` raises `KafkaTimeoutError` on timeout, consistent with `send_and_wait()`.
- The existing `send()` / `send_and_wait()` API is completely unaffected.
- All delivery futures resolve correctly upon broker acknowledgement.

---

**Edge cases to handle:**
- `send_batch()` called on a zero-record batch — decide on one behaviour (error or no-op), implement it, and document it in a docstring.
- Two coroutines concurrently calling `send_batch()` on different batches for the same partition — must be safe.
- `producer.stop()` called while `send_batch()` is awaiting — must not hang; futures should be cancelled or rejected.
- `timeout=0` — must raise `KafkaTimeoutError` immediately if the batch cannot be queued synchronously.

---

**Testing requirements:**
- Add at least one unit test in `tests/test_message_accumulator.py` covering `BatchBuilder.append()` filling up and returning `None`.
- Add at least two integration tests in `tests/test_producer.py`:
  - Happy path: create batch, append 100 records, send, verify consumer receives all 100 on the correct partition.
  - Error path: verify `KafkaTimeoutError` is raised when broker is unavailable within the timeout window.
- Ensure `make test FLAGS="-k batch"` passes cleanly.

---

**Style notes:**
- Follow existing code conventions in `producer.py` (type hints, docstrings in NumPy style if present, `async def` for any blocking I/O).
- Do not introduce any new third-party dependencies.
- Provide a brief update to `CHANGES.rst` noting the new feature.

---

*I declare that all written content in this assessment is my own work, created without the use of AI language models or automated writing tools. All technical analysis and documentation reflects my personal understanding and has been written in my own words.*
