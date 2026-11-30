package eu.dnetlib.iis.wf.importer.content;

/**
 * Outcome of a single content retrieval attempt.
 *
 * <p>It travels as <b>data</b>, carried by {@link RetrievedContent} / {@link RetrievedText}, instead
 * of being counted through a Spark accumulator. That is what makes the retrieval counters exact: an
 * accumulator updated inside a {@code mapPartitions} transformation is re-applied by every task
 * retry -- and the failures these counters measure (dead links, throttling, timeouts) are precisely
 * what makes tasks retry -- whereas a record is counted once, by the single consumer that inspects
 * it.</p>
 *
 * <p>The reported keys are unchanged: {@code correct}, {@code invalid.sizeInvalid},
 * {@code invalid.sizeExceeded}, {@code invalid.unavailable}.</p>
 */
public enum RetrievalOutcome {

    /** Content retrieved (and within the size limits). */
    CORRECT,

    /** Declared or actual size is not greater than 0. */
    SIZE_INVALID,

    /** Declared size exceeds {@code -maxFileSizeMb}. */
    SIZE_EXCEEDED,

    /** Any other retrieval failure (missing object, 403, throttling, timeout, ...). */
    UNAVAILABLE
}
