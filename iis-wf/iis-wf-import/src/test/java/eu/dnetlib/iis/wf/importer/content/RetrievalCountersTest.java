package eu.dnetlib.iis.wf.importer.content;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/**
 * Tests for {@link RetrievalCounters}, the task-local counter holder used instead of Spark
 * accumulators (which every task retry would re-apply).
 */
public class RetrievalCountersTest {

    @Test
    public void shouldCountEveryOutcome() {
        // given
        RetrievalCounters counters = new RetrievalCounters();

        // when
        counters.record(RetrievalOutcome.CORRECT);
        counters.record(RetrievalOutcome.CORRECT);
        counters.record(RetrievalOutcome.SIZE_INVALID);
        counters.record(RetrievalOutcome.SIZE_EXCEEDED);
        counters.record(RetrievalOutcome.UNAVAILABLE);
        counters.record(RetrievalOutcome.UNAVAILABLE);
        counters.record(null);

        // then
        assertEquals(2, counters.getCorrect());
        assertEquals(1, counters.getSizeInvalid());
        assertEquals(1, counters.getSizeExceeded());
        assertEquals(2, counters.getUnavailable());
        assertEquals(6, counters.total());
    }

    @Test
    public void shouldAddCountersOfAnotherTask() {
        // given
        RetrievalCounters firstPartition = new RetrievalCounters();
        firstPartition.record(RetrievalOutcome.CORRECT);
        firstPartition.record(RetrievalOutcome.UNAVAILABLE);
        RetrievalCounters secondPartition = new RetrievalCounters();
        secondPartition.record(RetrievalOutcome.CORRECT);
        secondPartition.record(RetrievalOutcome.SIZE_EXCEEDED);

        // when
        firstPartition.add(secondPartition);
        firstPartition.add(null);

        // then
        assertEquals(2, firstPartition.getCorrect());
        assertEquals(0, firstPartition.getSizeInvalid());
        assertEquals(1, firstPartition.getSizeExceeded());
        assertEquals(1, firstPartition.getUnavailable());
        assertEquals(4, firstPartition.total());
    }
}
