package eu.dnetlib.iis.wf.importer.content;

import java.io.Serializable;

import eu.dnetlib.iis.metadataextraction.schemas.DocumentText;

/**
 * One element per input {@link eu.dnetlib.iis.importer.auxiliary.schemas.DocumentContentUrl}: either
 * the retrieved text (the PMC/JATS XML record), or the reason the record was skipped.
 *
 * <p>PMC counterpart of {@link RetrievedContent}; the reasoning is identical.</p>
 */
public final class RetrievedText implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Retrieved text; {@code null} unless the outcome is {@link RetrievalOutcome#CORRECT}. */
    public final DocumentText text;

    public final RetrievalOutcome outcome;

    private RetrievedText(DocumentText text, RetrievalOutcome outcome) {
        this.text = text;
        this.outcome = outcome;
    }

    public static RetrievedText correct(DocumentText text) {
        return new RetrievedText(text, RetrievalOutcome.CORRECT);
    }

    public static RetrievedText skipped(RetrievalOutcome outcome) {
        return new RetrievedText(null, outcome);
    }

    public boolean isCorrect() {
        return text != null;
    }

    @Override
    public String toString() {
        return "RetrievedText[id=" + (text == null ? null : text.getId()) + ", outcome=" + outcome + "]";
    }
}
