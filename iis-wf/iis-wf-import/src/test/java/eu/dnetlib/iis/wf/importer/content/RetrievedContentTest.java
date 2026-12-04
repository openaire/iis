package eu.dnetlib.iis.wf.importer.content;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;

import org.junit.jupiter.api.Test;

import eu.dnetlib.iis.importer.schemas.DocumentContent;

/**
 * Tests for {@link RetrievedContent}: the retrieval outcome travels as data, so the single consumer
 * of the content stage can count it exactly.
 */
public class RetrievedContentTest {

    @Test
    public void shouldCarryRetrievedContent() {
        // given
        DocumentContent content = DocumentContent.newBuilder()
                .setId("doc-1")
                .setPdf(ByteBuffer.wrap("pdf".getBytes()))
                .build();

        // when
        RetrievedContent retrieved = RetrievedContent.correct(content);

        // then
        assertTrue(retrieved.isCorrect());
        assertEquals(RetrievalOutcome.CORRECT, retrieved.outcome);
        assertSame(content, retrieved.content);
    }

    @Test
    public void shouldCarrySkipReasonWithoutContent() {
        // when
        RetrievedContent retrieved = RetrievedContent.skipped(RetrievalOutcome.UNAVAILABLE);

        // then
        assertFalse(retrieved.isCorrect());
        assertEquals(RetrievalOutcome.UNAVAILABLE, retrieved.outcome);
        assertNull(retrieved.content);
    }
}
