package eu.dnetlib.iis.wf.importer.content;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;

import com.amazonaws.services.s3.AmazonS3;

/**
 * Tests for the resource lifecycle of {@link ContentRetrievalContext}.
 *
 * <p>Each partition builds its own context and therefore its own S3 client, holding an HTTP
 * connection pool and an idle-connection reaper thread. Spark reuses executor JVMs across
 * partitions, so the context must be closeable and closing it must be safe in every situation
 * (never created, already closed, failing shutdown).</p>
 */
public class ContentRetrievalContextTest {

    @Test
    public void shouldShutDownTheS3ClientExactlyOnce() {
        // given
        ContentRetrievalContext context = new ContentRetrievalContext(1000, 1000, null);
        AmazonS3 client = mock(AmazonS3.class);
        context.setS3Client(client);

        // when
        context.close();
        // closing twice happens in practice: on normal partition exhaustion and again from the
        // Spark task completion listener
        context.close();

        // then
        verify(client, times(1)).shutdown();
        assertNull(context.getS3Client());
    }

    @Test
    public void shouldTolerateCloseWithoutS3Client() {
        // given: no object store endpoint configured -> no client was created
        ContentRetrievalContext context = new ContentRetrievalContext(1000, 1000, null);
        assertNull(context.getS3Client());

        // when/then
        assertDoesNotThrow(context::close);
        assertDoesNotThrow(context::close);
    }

    @Test
    public void shouldNotPropagateShutdownFailures() {
        // given
        ContentRetrievalContext context = new ContentRetrievalContext(1000, 1000, null);
        AmazonS3 client = mock(AmazonS3.class);
        doThrow(new RuntimeException("connection pool already closed")).when(client).shutdown();
        context.setS3Client(client);

        // when/then: a cleanup failure must never mask the outcome of the partition
        assertDoesNotThrow(context::close);
        assertNull(context.getS3Client());
    }
}
