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
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.beust.jcommander.JCommander;

import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.importer.auxiliary.schemas.DocumentContentUrl;
import eu.dnetlib.iis.wf.importer.ImportWorkflowRuntimeParameters;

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

    @Test
    public void shouldParseSharedRetrievalOptionsForPdfCommand() {
        DocumentContentUrlBasedImporterJob.Params cliParams = new DocumentContentUrlBasedImporterJob.Params();
        new JCommander(cliParams).parse("-input=input", "-output=output", "-maxFileSizeMb=7",
                "-contentConnectionTimeout=123", "-contentReadTimeout=456",
                "-objectstoreS3Endpoint=endpoint", "-objectstoreS3KeystoreLocation=keystore");

        assertEquals("input", cliParams.input);
        assertEquals("output", cliParams.output);
        assertEquals("7", cliParams.maxFileSizeMb);
        assertEquals(123, cliParams.contentConnectionTimeout);
        assertEquals(456, cliParams.contentReadTimeout);
        assertEquals("endpoint", cliParams.objectstoreS3Endpoint);
        assertEquals("keystore", cliParams.objectstoreS3KeystoreLocation);
    }

    @Test
    public void shouldCombineSharedParametersWithDriverHadoopConfiguration() {
        ContentRetrievalSparkSupport.Params sharedParams = new ContentRetrievalSparkSupport.Params();
        sharedParams.hadoopConf = new HashMap<>();
        sharedParams.hadoopConf.put(ImportWorkflowRuntimeParameters.IMPORT_CONTENT_MAX_FILE_SIZE_MB, "2");
        sharedParams.hadoopConf.put(ImportWorkflowRuntimeParameters.IMPORT_CONTENT_CONNECTION_TIMEOUT, "999");
        sharedParams.contentConnectionTimeout = 123;
        sharedParams.contentReadTimeout = 456;

        try (ContentRetrievalContext context = ContentRetrievalSparkSupport.createRetrievalContext(sharedParams)) {
            assertEquals(2048, context.getMaxFileSizeKB());
            assertEquals(123, context.getConnectionTimeout());
            assertEquals(456, context.getReadTimeout());
        }

        sharedParams.maxFileSizeMb = "3";
        try (ContentRetrievalContext context = ContentRetrievalSparkSupport.createRetrievalContext(sharedParams)) {
            assertEquals(3072, context.getMaxFileSizeKB());
        }
    }

    @Test
    public void shouldUseSharedParametersInBothSparkImporters() throws IOException {
        String text = "retrieved content";
        Path stored = Files.write(tempDir.resolve("content"), text.getBytes(StandardCharsets.UTF_8));
        List<DocumentContentUrl> input = Arrays.asList(
                url("correct", stored.toUri().toString(), 1),
                url("too-large", stored.toUri().toString(), 1025));
        ContentRetrievalSparkSupport.Params sharedParams = new ContentRetrievalSparkSupport.Params();
        SparkConf sparkConf = new SparkConf().setAppName(getClass().getSimpleName()).setMaster("local[1]")
                .set("spark.driver.host", "127.0.0.1").set("spark.ui.enabled", "false");

        try (JavaSparkContext sc = new JavaSparkContext(sparkConf)) {
            sc.hadoopConfiguration().set(ImportWorkflowRuntimeParameters.IMPORT_CONTENT_MAX_FILE_SIZE_MB, "1");
            List<RetrievedContent> content = DocumentContentUrlBasedImporterJob
                    .importContent(sc, sc.parallelize(input), sharedParams).collect();
            List<RetrievedText> texts = DocumentTextUrlBasedImporterJob
                    .importText(sc, sc.parallelize(input), sharedParams).collect();

            assertEquals(RetrievalOutcome.CORRECT, content.get(0).outcome);
            assertArrayEquals(text.getBytes(StandardCharsets.UTF_8), toBytes(content.get(0).content.getPdf()));
            assertEquals(RetrievalOutcome.SIZE_EXCEEDED, content.get(1).outcome);
            assertEquals(RetrievalOutcome.CORRECT, texts.get(0).outcome);
            assertEquals(text, texts.get(0).text.getText().toString());
            assertEquals(RetrievalOutcome.SIZE_EXCEEDED, texts.get(1).outcome);
        }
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
