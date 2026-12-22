package eu.dnetlib.iis.wf.importer.content;

import java.io.Serializable;

import eu.dnetlib.iis.importer.schemas.DocumentContent;

/**
 * One element per input {@link eu.dnetlib.iis.importer.auxiliary.schemas.DocumentContentUrl}: either
 * the retrieved content, or the reason the record was skipped.
 *
 * <p>Producing a record for every input is what allows the consumer to count the retrieval outcomes
 * exactly, in the same job that consumes the content, without persisting the (large) content bytes
 * and without Spark accumulators.</p>
 */
public final class RetrievedContent implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Retrieved content; {@code null} unless the outcome is {@link RetrievalOutcome#CORRECT}. */
    public final DocumentContent content;

    public final RetrievalOutcome outcome;

    private RetrievedContent(DocumentContent content, RetrievalOutcome outcome) {
        this.content = content;
        this.outcome = outcome;
    }

    public static RetrievedContent correct(DocumentContent content) {
        return new RetrievedContent(content, RetrievalOutcome.CORRECT);
    }

    public static RetrievedContent skipped(RetrievalOutcome outcome) {
        return new RetrievedContent(null, outcome);
    }

    public boolean isCorrect() {
        return content != null;
    }

    @Override
    public String toString() {
        return "RetrievedContent[id=" + (content == null ? null : content.getId()) + ", outcome=" + outcome + "]";
    }
}
