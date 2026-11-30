package eu.dnetlib.iis.wf.importer.content;

import java.io.Serializable;

/**
 * Retrieval counters aggregated from {@link RetrievalOutcome}s.
 *
 * <p>Counted inside the task that produces the records (one instance per task) and returned as part
 * of the job result, so the totals are exact: retried or speculatively executed tasks contribute
 * their counters once, and only when their attempt succeeds.</p>
 */
public final class RetrievalCounters implements Serializable {

    private static final long serialVersionUID = 1L;

    private long correct;
    private long sizeInvalid;
    private long sizeExceeded;
    private long unavailable;

    /** Records the given outcome; {@code null} (no attempt made) is ignored. */
    public void record(RetrievalOutcome outcome) {
        if (outcome == null) {
            return;
        }
        switch (outcome) {
            case CORRECT:
                correct++;
                break;
            case SIZE_INVALID:
                sizeInvalid++;
                break;
            case SIZE_EXCEEDED:
                sizeExceeded++;
                break;
            case UNAVAILABLE:
                unavailable++;
                break;
            default:
                throw new IllegalArgumentException("unsupported outcome: " + outcome);
        }
    }

    /** Adds the given counters to this instance. */
    public void add(RetrievalCounters other) {
        if (other == null) {
            return;
        }
        this.correct += other.correct;
        this.sizeInvalid += other.sizeInvalid;
        this.sizeExceeded += other.sizeExceeded;
        this.unavailable += other.unavailable;
    }

    /** Total number of input records accounted for. */
    public long total() {
        return correct + sizeInvalid + sizeExceeded + unavailable;
    }

    public long getCorrect() {
        return correct;
    }

    public long getSizeInvalid() {
        return sizeInvalid;
    }

    public long getSizeExceeded() {
        return sizeExceeded;
    }

    public long getUnavailable() {
        return unavailable;
    }

    @Override
    public String toString() {
        return "RetrievalCounters[correct=" + correct + ", sizeInvalid=" + sizeInvalid
                + ", sizeExceeded=" + sizeExceeded + ", unavailable=" + unavailable + "]";
    }
}
