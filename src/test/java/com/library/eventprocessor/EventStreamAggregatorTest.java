package com.library.eventprocessor;

import com.library.eventprocessor.aggregator.EventStreamAggregator;
import com.library.eventprocessor.model.Event;
import com.library.eventprocessor.model.EventStats;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link EventStreamAggregator}.
 *
 * <p>Tests are grouped by concern so that failures are easy to diagnose.
 */
@DisplayName("EventStreamAggregator")
class EventStreamAggregatorTest {

    // -------------------------------------------------------------------------
    // Edge cases
    // -------------------------------------------------------------------------

    @Nested
    @DisplayName("Edge cases")
    class EdgeCases {

        @Test
        @DisplayName("empty stream returns empty map")
        void emptyStream() {
            Map<String, EventStats> result = EventStreamAggregator.aggregate(Stream.empty());
            assertNotNull(result);
            assertTrue(result.isEmpty());
        }

        @Test
        @DisplayName("single valid event")
        void singleValidEvent() {
            Event e = new Event("id-1", 1_000L, 42.0);
            Map<String, EventStats> result = EventStreamAggregator.aggregate(Stream.of(e));

            assertEquals(1, result.size());
            EventStats stats = result.get("id-1");
            assertNotNull(stats);
            assertEquals(1L, stats.count());
            assertEquals(1_000L, stats.minTimestamp());
            assertEquals(1_000L, stats.maxTimestamp());
            assertEquals(42.0, stats.mean(), 1e-9);
        }

        @Test
        @DisplayName("null stream reference throws NullPointerException")
        void nullStreamThrows() {
            assertThrows(NullPointerException.class,
                    () -> EventStreamAggregator.aggregate(null));
        }

        @Test
        @DisplayName("stream containing only invalid events returns empty map")
        void allInvalidEvents() {
            Stream<Event> events = Stream.of(
                    new Event("a", 1L, Double.NaN),
                    new Event("b", 2L, -1.0),
                    new Event("c", 3L, -0.001)
            );
            Map<String, EventStats> result = EventStreamAggregator.aggregate(events);
            assertTrue(result.isEmpty());
        }
    }

    // -------------------------------------------------------------------------
    // Validation
    // -------------------------------------------------------------------------

    @Nested
    @DisplayName("Invalid event filtering")
    class InvalidEventFiltering {

        @Test
        @DisplayName("NaN values are discarded")
        void nanValueDiscarded() {
            Stream<Event> events = Stream.of(
                    new Event("x", 100L, Double.NaN),
                    new Event("x", 200L, 10.0)
            );
            EventStats stats = EventStreamAggregator.aggregate(events).get("x");
            assertNotNull(stats);
            assertEquals(1L, stats.count(), "only the valid event should be counted");
            assertEquals(10.0, stats.mean(), 1e-9);
        }

        @Test
        @DisplayName("negative values are discarded")
        void negativeValueDiscarded() {
            Stream<Event> events = Stream.of(
                    new Event("x", 100L, -5.0),
                    new Event("x", 200L, 20.0)
            );
            EventStats stats = EventStreamAggregator.aggregate(events).get("x");
            assertNotNull(stats);
            assertEquals(1L, stats.count());
            assertEquals(20.0, stats.mean(), 1e-9);
        }

        @Test
        @DisplayName("zero value is valid (boundary)")
        void zeroValueIsValid() {
            Event e = new Event("zero", 500L, 0.0);
            EventStats stats = EventStreamAggregator.aggregate(Stream.of(e)).get("zero");
            assertNotNull(stats);
            assertEquals(1L, stats.count());
            assertEquals(0.0, stats.mean(), 1e-9);
        }

        @Test
        @DisplayName("null event references within stream are discarded gracefully")
        void nullEventInStream() {
            // EventValidator.isValid(null) returns false — no NPE in the pipeline
            Stream<Event> events = Stream.of(
                    new Event("a", 1L, 5.0),
                    null,
                    new Event("a", 2L, 15.0)
            );
            EventStats stats = EventStreamAggregator.aggregate(events).get("a");
            assertNotNull(stats);
            assertEquals(2L, stats.count());
        }
    }

    // -------------------------------------------------------------------------
    // Deduplication
    // -------------------------------------------------------------------------

    @Nested
    @DisplayName("Duplicate handling")
    class DuplicateHandling {

        @Test
        @DisplayName("exact duplicates (same id + timestamp) are counted once")
        void exactDuplicatesDeduped() {
            Stream<Event> events = Stream.of(
                    new Event("dup", 1_000L, 10.0),
                    new Event("dup", 1_000L, 10.0),  // duplicate
                    new Event("dup", 1_000L, 99.0)   // same ts, different value — still a dup
            );
            EventStats stats = EventStreamAggregator.aggregate(events).get("dup");
            assertNotNull(stats);
            assertEquals(1L, stats.count(), "only one event per id+timestamp should be counted");
            assertEquals(10.0, stats.mean(), 1e-9, "first occurrence is retained");
        }

        @Test
        @DisplayName("same id with different timestamps are distinct events")
        void sameIdDifferentTimestampsAreDistinct() {
            Stream<Event> events = Stream.of(
                    new Event("id", 1L, 10.0),
                    new Event("id", 2L, 20.0),
                    new Event("id", 3L, 30.0)
            );
            EventStats stats = EventStreamAggregator.aggregate(events).get("id");
            assertNotNull(stats);
            assertEquals(3L, stats.count());
            assertEquals(20.0, stats.mean(), 1e-9); // (10 + 20 + 30) / 3
        }
    }

    // -------------------------------------------------------------------------
    // Aggregation correctness
    // -------------------------------------------------------------------------

    @Nested
    @DisplayName("Aggregation correctness")
    class AggregationCorrectness {

        @Test
        @DisplayName("min and max timestamps are correct for out-of-order events")
        void minMaxTimestampsOutOfOrder() {
            Stream<Event> events = Stream.of(
                    new Event("t", 500L, 1.0),
                    new Event("t", 100L, 2.0),  // earliest
                    new Event("t", 900L, 3.0)   // latest
            );
            EventStats stats = EventStreamAggregator.aggregate(events).get("t");
            assertNotNull(stats);
            assertEquals(100L, stats.minTimestamp());
            assertEquals(900L, stats.maxTimestamp());
        }

        @Test
        @DisplayName("mean is computed correctly for multiple events")
        void meanCorrectness() {
            Stream<Event> events = Stream.of(
                    new Event("m", 1L, 1.0),
                    new Event("m", 2L, 2.0),
                    new Event("m", 3L, 3.0),
                    new Event("m", 4L, 4.0),
                    new Event("m", 5L, 5.0)
            );
            EventStats stats = EventStreamAggregator.aggregate(events).get("m");
            assertNotNull(stats);
            assertEquals(5L, stats.count());
            assertEquals(3.0, stats.mean(), 1e-9); // (1+2+3+4+5)/5 = 3.0
        }

        @Test
        @DisplayName("multiple ids are aggregated independently")
        void multipleIds() {
            Stream<Event> events = Stream.of(
                    new Event("a", 1L, 10.0),
                    new Event("b", 2L, 20.0),
                    new Event("a", 3L, 30.0),
                    new Event("b", 4L, 40.0)
            );
            Map<String, EventStats> result = EventStreamAggregator.aggregate(events);

            assertEquals(2, result.size());

            EventStats statsA = result.get("a");
            assertEquals(2L, statsA.count());
            assertEquals(20.0, statsA.mean(), 1e-9);
            assertEquals(1L, statsA.minTimestamp());
            assertEquals(3L, statsA.maxTimestamp());

            EventStats statsB = result.get("b");
            assertEquals(2L, statsB.count());
            assertEquals(30.0, statsB.mean(), 1e-9);
        }

        @Test
        @DisplayName("result map is unmodifiable")
        void resultMapIsUnmodifiable() {
            Map<String, EventStats> result =
                    EventStreamAggregator.aggregate(Stream.of(new Event("x", 1L, 1.0)));
            assertThrows(UnsupportedOperationException.class,
                    () -> result.put("injected", null));
        }
    }

    // -------------------------------------------------------------------------
    // Parallel execution
    // -------------------------------------------------------------------------

    @Nested
    @DisplayName("Parallel execution")
    class ParallelExecution {

        private static final int EVENTS_PER_ID = 1_000;
        private static final int NUM_IDS = 10;

        @Test
        @DisplayName("parallel stream produces same result as sequential stream")
        void parallelMatchesSequential() {
            List<Event> events = buildLargeDataset(NUM_IDS, EVENTS_PER_ID);

            Map<String, EventStats> sequential =
                    EventStreamAggregator.aggregate(events.stream());
            Map<String, EventStats> parallel =
                    EventStreamAggregator.aggregate(events.parallelStream());

            assertEquals(sequential.keySet(), parallel.keySet(),
                    "Both modes should produce the same set of ids");

            for (String id : sequential.keySet()) {
                EventStats seq = sequential.get(id);
                EventStats par = parallel.get(id);
                assertEquals(seq.count(), par.count(), "count mismatch for id=" + id);
                assertEquals(seq.minTimestamp(), par.minTimestamp(), "minTs mismatch for id=" + id);
                assertEquals(seq.maxTimestamp(), par.maxTimestamp(), "maxTs mismatch for id=" + id);
                assertEquals(seq.mean(), par.mean(), 1e-6, "mean mismatch for id=" + id);
            }
        }

        @Test
        @DisplayName("parallel deduplication is correct under high contention")
        void parallelDeduplicationCorrect() {
            // Every event is a duplicate; only 1 per id should survive.
            List<Event> events = new ArrayList<>();
            for (int i = 0; i < 500; i++) {
                events.add(new Event("shared", 42L, (double) i)); // same id + ts = dup
            }

            EventStats stats = EventStreamAggregator
                    .aggregate(events.parallelStream())
                    .get("shared");

            assertNotNull(stats);
            assertEquals(1L, stats.count(),
                    "Only one event should survive deduplication under parallel load");
        }

        // --- helpers ---------------------------------------------------------

        private List<Event> buildLargeDataset(int numIds, int eventsPerIdCount) {
            List<Event> list = new ArrayList<>(numIds * eventsPerIdCount);
            for (int i = 0; i < numIds; i++) {
                String id = "id-" + i;
                for (int j = 0; j < eventsPerIdCount; j++) {
                    list.add(new Event(id, (long) j, j * 1.5));
                }
            }
            // Shuffle to simulate out-of-order delivery
            java.util.Collections.shuffle(list, ThreadLocalRandom.current());
            return list;
        }
    }

    // -------------------------------------------------------------------------
    // Numerical stability
    // -------------------------------------------------------------------------

    @Nested
    @DisplayName("Numerical stability (Welford's algorithm)")
    class NumericalStability {

        @Test
        @DisplayName("mean is numerically stable for large streams of similar values")
        void meanStableForLargeStream() {
            // Using a naive sum then divide would lose precision here.
            double base = 1_000_000_000.0;
            int n = 10_000;
            // All values are base + tiny increment; true mean = base + 0.5
            Stream<Event> events = IntStream.range(0, n)
                    .mapToObj(i -> new Event("s", (long) i, base + (i % 2)));

            EventStats stats = EventStreamAggregator.aggregate(events).get("s");
            assertNotNull(stats);
            assertEquals(n, stats.count());
            // True mean = base + 0.5
            assertEquals(base + 0.5, stats.mean(), 1e-4,
                    "Welford's algorithm should maintain precision for large similar values");
        }
    }

    // -------------------------------------------------------------------------
    // API contract
    // -------------------------------------------------------------------------

    @Nested
    @DisplayName("API contract")
    class ApiContract {

        @Test
        @DisplayName("Event record enforces non-null id at construction")
        void eventNullIdThrows() {
            assertThrows(IllegalArgumentException.class,
                    () -> new Event(null, 1L, 1.0));
        }

        @Test
        @DisplayName("EventStats toString is non-null and informative")
        void eventStatsToString() {
            EventStats stats = new EventStats("abc", 5L, 100L, 500L, 3.14);
            String str = stats.toString();
            assertNotNull(str);
            assertTrue(str.contains("abc"));
            assertTrue(str.contains("5"));
        }
    }
}
