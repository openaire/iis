package eu.dnetlib.iis.wf.importer.content;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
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
 * Tests for the retrieval outcomes emitted by {@link DocumentTextUrlBasedImporterJob} (the PMC/JATS
 * path) and for the report entries built from them.
 */
public class DocumentTextUrlBasedImporterJobTest {

    @TempDir
    public Path tempDir;

    private DocumentContentUrlBasedImporterJob.Params params;

    @BeforeEach
    public void beforeEach() {
        params = new DocumentContentUrlBasedImporterJob.Params();
        params.maxFileSizeMb = "1";
        params.contentConnectionTimeout = 1000;
        params.contentReadTimeout = 1000;
    }

    @Test
    public void shouldEmitOneOutcomePerInputRecord() throws IOException {
        // given
        String xml = "<article><front/></article>";
        Path stored = Files.write(tempDir.resolve("record.xml"), xml.getBytes(StandardCharsets.UTF_8));
        List<DocumentContentUrl> input = Arrays.asList(
                url("correct", stored.toUri().toString(), 1),
                url("invalid-size", tempDir.resolve("not-read-1.xml").toUri().toString(), 0),
                url("size-exceeded", tempDir.resolve("not-read-2.xml").toUri().toString(), 4096),
                // empty resource: the retrieval reports a size of 0 -> InvalidSizeException
                url("empty-resource", tempDir.resolve("missing.xml").toUri().toString(), 1),
                // url that cannot be resolved at all -> generic retrieval failure
                url("unavailable", "unknown-scheme://missing/resource.xml", 1));

        // when
        Iterator<RetrievedText> iterator =
                new DocumentTextUrlBasedImporterJob.TextRetrievalIterator(input.iterator(), params);
        List<RetrievedText> retrieved = new ArrayList<>();
        iterator.forEachRemaining(retrieved::add);

        // then
        assertEquals(5, retrieved.size());

        assertTrue(retrieved.get(0).isCorrect());
        assertEquals(RetrievalOutcome.CORRECT, retrieved.get(0).outcome);
        assertEquals("correct", retrieved.get(0).text.getId().toString());
        assertEquals(xml, retrieved.get(0).text.getText().toString());

        assertEquals(RetrievalOutcome.SIZE_INVALID, retrieved.get(1).outcome);
        assertFalse(retrieved.get(1).isCorrect());
        assertNull(retrieved.get(1).text);

        assertEquals(RetrievalOutcome.SIZE_EXCEEDED, retrieved.get(2).outcome);
        assertEquals(RetrievalOutcome.SIZE_INVALID, retrieved.get(3).outcome);
        assertEquals(RetrievalOutcome.UNAVAILABLE, retrieved.get(4).outcome);
    }

    @Test
    public void shouldBuildReportEntriesFromCounters() {
        // given
        RetrievalCounters counters = new RetrievalCounters();
        counters.record(RetrievalOutcome.CORRECT);
        counters.record(RetrievalOutcome.SIZE_EXCEEDED);
        counters.record(RetrievalOutcome.UNAVAILABLE);

        // when
        Map<String, String> values = toValues(DocumentTextUrlBasedImporterJob.reportEntries(
                counters, DocumentTextUrlBasedImporterJob.DEFAULT_REPORT_PREFIX));

        // then
        assertEquals("1", values.get("import.contents.jats.correct"));
        assertEquals("0", values.get("import.contents.jats.invalid.sizeInvalid"));
        assertEquals("1", values.get("import.contents.jats.invalid.sizeExceeded"));
        assertEquals("1", values.get("import.contents.jats.invalid.unavailable"));
    }

    private static DocumentContentUrl url(String id, String location, long sizeKb) {
        return DocumentContentUrl.newBuilder()
                .setId(id)
                .setUrl(location)
                .setMimeType("application/xml")
                .setContentSizeKB(sizeKb)
                .build();
    }

    private static Map<String, String> toValues(List<ReportEntry> entries) {
        return entries.stream().collect(Collectors.toMap(
                entry -> entry.getKey().toString(), entry -> entry.getValue().toString()));
    }
}
