package eu.dnetlib.iis.wf.importer.content;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

import org.junit.jupiter.api.Test;

import eu.dnetlib.iis.importer.auxiliary.schemas.DocumentContentUrl;

/**
 * Tests for the per-port counting pass of {@link DocumentContentUrlDispatcherJob}.
 *
 * <p>The counts are the job's result (one map per partition) instead of accumulator updates, so the
 * numbers are exact and are guaranteed to describe the records actually dispatched to each port.</p>
 */
public class DocumentContentUrlDispatcherJobTest {

    private static final Map<String, String> MIME_TYPE_TO_PORT = buildMimeTypeToPortMap();

    @Test
    public void shouldCountRecordsPerPort() {
        // given
        Iterator<DocumentContentUrl> partition = Arrays.asList(
                url("1", "application/pdf"),
                url("2", "application/pdf"),
                url("3", "text/html"),
                url("4", "unhandled/type"),
                url("5", null)).iterator();

        // when
        Map<String, Long> counts = singleResult(DocumentContentUrlDispatcherJob
                .countPerPort(partition, MIME_TYPE_TO_PORT));

        // then
        assertEquals(2, counts.size());
        assertEquals(2L, counts.get("pdf"));
        assertEquals(1L, counts.get("html"));
    }

    @Test
    public void shouldResolveMimeTypesCaseInsensitively() {
        // given
        Iterator<DocumentContentUrl> partition = Arrays.asList(
                url("1", "application/PDF"),
                url("2", "TEXT/HTML")).iterator();

        // when
        Map<String, Long> counts = singleResult(DocumentContentUrlDispatcherJob
                .countPerPort(partition, MIME_TYPE_TO_PORT));

        // then
        assertEquals(1L, counts.get("pdf"));
        assertEquals(1L, counts.get("html"));
    }

    @Test
    public void shouldReturnEmptyCountsForEmptyPartition() {
        // when
        Map<String, Long> counts = singleResult(DocumentContentUrlDispatcherJob
                .countPerPort(Arrays.<DocumentContentUrl>asList().iterator(), MIME_TYPE_TO_PORT));

        // then
        assertEquals(0, counts.size());
    }

    private static Map<String, Long> singleResult(Iterator<Map<String, Long>> results) {
        Map<String, Long> counts = results.next();
        // one element per partition: the job result must not contain more
        assertEquals(false, results.hasNext());
        return counts;
    }

    private static Map<String, String> buildMimeTypeToPortMap() {
        Map<String, String> map = new HashMap<>();
        map.put("application/pdf", "pdf");
        map.put("text/html", "html");
        return map;
    }

    private static DocumentContentUrl url(String id, String mimeType) {
        return DocumentContentUrl.newBuilder()
                .setId(id)
                .setUrl("file:///irrelevant/" + id + ".bin")
                .setMimeType(mimeType)
                .setContentSizeKB(1)
                .build();
    }
}
