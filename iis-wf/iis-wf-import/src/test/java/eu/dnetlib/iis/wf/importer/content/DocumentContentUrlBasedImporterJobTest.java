package eu.dnetlib.iis.wf.importer.content;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.importer.auxiliary.schemas.DocumentContentUrl;

/**
 * Tests for the retrieval outcomes emitted by {@link DocumentContentUrlBasedImporterJob} and for the
 * report entries built from them.
 *
 * <p>The iterator is exercised against {@code file://} urls (a stored file, a missing file) so no
 * object store or network is involved and every outcome is deterministic.</p>
 */
public class DocumentContentUrlBasedImporterJobTest {

    @TempDir
    public Path tempDir;

    private DocumentContentUrlBasedImporterJob.Params params;

    @BeforeEach
    public void beforeEach() {
        params = new DocumentContentUrlBasedImporterJob.Params();
        // 1 MB limit -> 1024 KB, so the "exceeded" record below is unambiguously above it
        params.maxFileSizeMb = "1";
        params.contentConnectionTimeout = 1000;
        params.contentReadTimeout = 1000;
    }

    @Test
    public void shouldEmitOneOutcomePerInputRecord() throws IOException {
        // given
        byte[] payload = "%PDF-1.4 stored content".getBytes(StandardCharsets.UTF_8);
        Path stored = Files.write(tempDir.resolve("stored.pdf"), payload);
        List<DocumentContentUrl> input = Arrays.asList(
                url("correct", stored.toUri().toString(), 1),
                url("invalid-size", tempDir.resolve("not-read-1.pdf").toUri().toString(), 0),
                url("size-exceeded", tempDir.resolve("not-read-2.pdf").toUri().toString(), 4096),
                // empty resource: the retrieval reports a size of 0 -> InvalidSizeException
                url("empty-resource", tempDir.resolve("missing.pdf").toUri().toString(), 1),
                // url that cannot be resolved at all -> generic retrieval failure
                url("unavailable", "unknown-scheme://missing/resource.pdf", 1));

        // when
        Iterator<RetrievedContent> iterator =
                new DocumentContentUrlBasedImporterJob.ContentRetrievalIterator(input.iterator(), params);
        List<RetrievedContent> retrieved = new ArrayList<>();
        iterator.forEachRemaining(retrieved::add);

        // then
        assertEquals(5, retrieved.size());

        assertTrue(retrieved.get(0).isCorrect());
        assertEquals(RetrievalOutcome.CORRECT, retrieved.get(0).outcome);
        assertEquals("correct", retrieved.get(0).content.getId().toString());
        assertArrayEquals(payload, toBytes(retrieved.get(0).content.getPdf()));

        assertEquals(RetrievalOutcome.SIZE_INVALID, retrieved.get(1).outcome);
        assertFalse(retrieved.get(1).isCorrect());
        assertNull(retrieved.get(1).content);

        assertEquals(RetrievalOutcome.SIZE_EXCEEDED, retrieved.get(2).outcome);

        assertEquals(RetrievalOutcome.SIZE_INVALID, retrieved.get(3).outcome);

        // a retrieval failure is reported as unavailable, it does not fail the job
        assertEquals(RetrievalOutcome.UNAVAILABLE, retrieved.get(4).outcome);
    }

    @Test
    public void shouldBuildReportEntriesFromCounters() {
        // given
        RetrievalCounters counters = new RetrievalCounters();
        counters.record(RetrievalOutcome.CORRECT);
        counters.record(RetrievalOutcome.CORRECT);
        counters.record(RetrievalOutcome.SIZE_INVALID);
        counters.record(RetrievalOutcome.SIZE_EXCEEDED);
        counters.record(RetrievalOutcome.UNAVAILABLE);

        // when
        Map<String, String> values = toValues(
                DocumentContentUrlBasedImporterJob.reportEntries(counters, "import.contents.pdf"));

        // then
        assertEquals(4, values.size());
        assertEquals("2", values.get("import.contents.pdf.correct"));
        assertEquals("1", values.get("import.contents.pdf.invalid.sizeInvalid"));
        assertEquals("1", values.get("import.contents.pdf.invalid.sizeExceeded"));
        assertEquals("1", values.get("import.contents.pdf.invalid.unavailable"));
    }

    @Test
    public void shouldUseThePdfPrefixByDefault() {
        // given
        RetrievalCounters counters = new RetrievalCounters();
        counters.record(RetrievalOutcome.CORRECT);

        // when
        Map<String, String> values = toValues(DocumentContentUrlBasedImporterJob.reportEntries(counters));

        // then
        assertEquals("1", values.get(DocumentContentUrlBasedImporterJob.DEFAULT_REPORT_PREFIX + ".correct"));
    }

    private static DocumentContentUrl url(String id, String location, long sizeKb) {
        return DocumentContentUrl.newBuilder()
                .setId(id)
                .setUrl(location)
                .setMimeType("application/pdf")
                .setContentSizeKB(sizeKb)
                .build();
    }

    private static byte[] toBytes(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return bytes;
    }

    private static Map<String, String> toValues(List<ReportEntry> entries) {
        assertNotNull(entries);
        return entries.stream().collect(Collectors.toMap(
                entry -> entry.getKey().toString(), entry -> entry.getValue().toString()));
    }
}
