package eu.dnetlib.iis.wf.importer.content;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import eu.dnetlib.iis.metadataextraction.schemas.DocumentText;

/**
 * Tests for {@link RetrievedText}, the PMC counterpart of {@link RetrievedContent}.
 */
public class RetrievedTextTest {

    @Test
    public void shouldCarryRetrievedText() {
        // given
        DocumentText text = DocumentText.newBuilder()
                .setId("pmc-1")
                .setText("<article/>")
                .build();

        // when
        RetrievedText retrieved = RetrievedText.correct(text);

        // then
        assertTrue(retrieved.isCorrect());
        assertEquals(RetrievalOutcome.CORRECT, retrieved.outcome);
        assertSame(text, retrieved.text);
    }

    @Test
    public void shouldCarrySkipReasonWithoutText() {
        // when
        RetrievedText retrieved = RetrievedText.skipped(RetrievalOutcome.SIZE_INVALID);

        // then
        assertFalse(retrieved.isCorrect());
        assertEquals(RetrievalOutcome.SIZE_INVALID, retrieved.outcome);
        assertNull(retrieved.text);
    }
}
