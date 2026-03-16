# Event Stream Processor

A thread-safe, stream-based Java library for aggregating domain events by ID.

---

## Building & Running Tests

**Prerequisites:** Java 17+, Maven 3.8+

```bash
# Clone / unzip, then from the project root:
mvn clean verify

# Run tests only (skip recompile if already built):
mvn test
```

All tests are in `src/test/java/com/library/eventprocessor/EventStreamAggregatorTest.java`.

---

## API

```java
// Sequential
Map<String, EventStats> stats = EventStreamAggregator.aggregate(events);

// Parallel (recommended for large streams)
Map<String, EventStats> stats = EventStreamAggregator.aggregate(events.parallel());
```

`EventStats` fields per id:

| Field          | Description                                       |
|----------------|---------------------------------------------------|
| `id`           | The event identifier                              |
| `count`        | Number of valid, deduplicated events              |
| `minTimestamp` | Earliest epoch-millis timestamp seen              |
| `maxTimestamp` | Latest epoch-millis timestamp seen                |
| `mean`         | Arithmetic mean of `value` across counted events  |

---

## Key Design Decisions

### Concurrency

The custom `Collector` (`EventStatsCollector`) is declared with `Collector.Characteristics.CONCURRENT` and `UNORDERED`. This instructs the JDK parallel stream runtime to call `accumulator()` from multiple threads on the **same** shared `ConcurrentHashMap` rather than creating per-thread containers and merging them. This approach:

- Avoids the memory overhead of maintaining N partial containers in a fork-join pool of N threads.
- Eliminates the combiner step entirely, simplifying the code path.
- Relies on `ConcurrentHashMap.computeIfAbsent` (atomic for a given key) to create `EventAccumulator` instances without race conditions.

Within each `EventAccumulator`:

| Concern          | Mechanism                   | Rationale                                                                  |
|------------------|-----------------------------|----------------------------------------------------------------------------|
| Event count      | `LongAdder`                 | Lower CAS contention than `AtomicLong` under high write parallelism        |
| Min/max timestamp| `AtomicLong` + CAS loop     | Lock-free; reads are rare vs. writes                                       |
| Running mean     | `synchronized` + Welford's  | Welford's avoids precision loss; sync scope is tiny (one arithmetic op)    |
| Deduplication    | `ConcurrentHashMap`-backed set | `Set.add()` returns `false` on duplicates — single atomic gate             |

### Memory Efficiency

The library is **stream-based**: events flow through the pipeline one at a time. No `List` or array materialises the full dataset.

Space complexity is **O(u + d)** where:
- `u` = number of unique event ids (one `EventAccumulator` each)
- `d` = total number of distinct `(id, timestamp)` pairs across the stream (the dedup sets)

In the worst case (no duplicates) `d` equals the total event count — this is unavoidable for correct deduplication without a full scan.

### Numerical Stability

Mean values are computed using **Welford's online algorithm**:

```
mean_n = mean_{n-1} + (x_n - mean_{n-1}) / n
```

A naive approach (`sum / count`) would lose floating-point precision for very large streams of similar large values. Welford's maintains a running mean that stays numerically close to the actual value at each step.

### Validation

`EventValidator.isValid(event)` is a stateless predicate applied early in the accumulator. Filtering is done before the `computeIfAbsent` call, so invalid events do not allocate an accumulator entry at all.

Invalid conditions:
- `event` is `null`
- `event.value()` is `NaN`
- `event.value()` is strictly negative (including `-0.0`)

### Deduplication

Duplicate events are defined as sharing the same `(id, timestamp)` pair. The first occurrence (in stream encounter order within a single thread) is retained. Under parallel execution, *one* occurrence is retained, but which one is non-deterministic — this is acceptable and documented.

---

## Assumptions

1. **Finite stream:** The stream terminates eventually. An infinite stream would fill the dedup sets without bound.
2. **Timestamp as duplicate key:** Two events with the same `id` and `timestamp` are duplicates regardless of their `value`.
3. **`id` is non-null:** Enforced at `Event` construction time via a compact constructor.
4. **Zero is valid:** A `value` of `0.0` is a legitimate observation.
5. **No clock skew limit:** There is no upper or lower bound validation on timestamps.
