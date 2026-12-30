package eu.dnetlib.iis.wf.metadataextraction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.stream.Collectors;

import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import eu.dnetlib.iis.audit.schemas.Fault;
import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.common.spark.TestWithSharedSparkSession;
import eu.dnetlib.iis.importer.schemas.DocumentContent;
import eu.dnetlib.iis.wf.importer.content.RetrievalOutcome;
import eu.dnetlib.iis.wf.importer.content.RetrievedContent;

/**
 * Tests for the counting pass of {@link MetadataExtractorJob}.
 *
 * <p>Only the outcomes are exercised here, so no Grobid/CERMINE parsing is involved: the point of
 * these tests is that the reported numbers are exact and that the retrieval counters (carried by
 * the per-partition trailer records) describe the whole content stage, including the records that
 * never reach the extractor.</p>
 */
public class MetadataExtractorJobTest extends TestWithSharedSparkSession {

    private JavaSparkContext sc;

    @BeforeEach
    public void beforeEach() {
        super.beforeEach();
        sc = JavaSparkContext.fromSparkContext(spark().sparkContext());
    }

    @Test
    public void shouldCountSkippedRetrievalsAndInvalidPdfHeaders() {
        // given
        List<RetrievedContent> input = Arrays.asList(
                RetrievedContent.skipped(RetrievalOutcome.SIZE_INVALID),
                RetrievedContent.skipped(RetrievalOutcome.SIZE_EXCEEDED),
                RetrievedContent.skipped(RetrievalOutcome.UNAVAILABLE),
                RetrievedContent.correct(content("doc-invalid-pdf", "not a pdf")));

        // when
        MetadataExtractorJob.ExtractionResult result =
                MetadataExtractorJob.extract(sc, sc.parallelize(input, 2), new MetadataExtractorJob.Params());

        // then: extraction counters -- the rejected header yields an empty marker record (so the
        // cache skips the document on the next run) together with the fault
        assertEquals(1, result.metaCount);
        assertEquals(1, result.faultCount);
        assertEquals(0, result.transientFaultCount);

        // and: retrieval counters, including the three records that were never extracted
        assertEquals(1, result.retrievalCounters.getCorrect());
        assertEquals(1, result.retrievalCounters.getSizeInvalid());
        assertEquals(1, result.retrievalCounters.getSizeExceeded());
        assertEquals(1, result.retrievalCounters.getUnavailable());
        assertEquals(4, result.retrievalCounters.total());

        // and: no trailer record leaked into the datastores
        List<eu.dnetlib.iis.metadataextraction.schemas.ExtractedDocumentMetadata> meta =
                result.meta.collect();
        assertEquals(1, meta.size());
        assertEquals("doc-invalid-pdf", meta.get(0).getId().toString());
        assertEquals(MetadataExtractorJob.EMPTY_META, meta.get(0).getPublicationTypeName().toString());
        List<Fault> faults = result.fault.collect();
        assertEquals(1, faults.size());

        // and: the report entries carry the same numbers
        Map<String, String> reports = result.reports.collect().stream().collect(Collectors.toMap(
                entry -> entry.getKey().toString(), entry -> entry.getValue().toString()));
        assertEquals("1", reports.get(MetadataExtractorJob.REPORT_KEY_PROCESSED_DOC_METADATA));
        assertEquals("1", reports.get(MetadataExtractorJob.REPORT_KEY_PROCESSED_FAULT_TOTAL));
        assertEquals("1", reports.get(MetadataExtractorJob.REPORT_KEY_PROCESSED_FAULT_INVALID_PDF));
    }

    @Test
    public void shouldSkipExcludedIdsButStillCountTheirRetrieval() {
        // given
        MetadataExtractorJob.Params params = new MetadataExtractorJob.Params();
        params.excludedIds = "doc-excluded";
        List<RetrievedContent> input = Arrays.asList(
                RetrievedContent.correct(content("doc-excluded", "not a pdf")),
                RetrievedContent.skipped(RetrievalOutcome.SIZE_INVALID));

        // when
        MetadataExtractorJob.ExtractionResult result =
                MetadataExtractorJob.extract(sc, sc.parallelize(input, 2), params);

        // then: the excluded document is not processed at all
        assertEquals(0, result.metaCount);
        assertEquals(0, result.faultCount);

        // and: it is still accounted for by the retrieval counters, exactly as the importer saw it
        assertEquals(2, result.retrievalCounters.total());
        assertEquals(1, result.retrievalCounters.getCorrect());
        assertEquals(1, result.retrievalCounters.getSizeInvalid());
    }

    @Test
    public void shouldPropagateUpstreamRetrievalFailures() {
        // given: the importer signals a configuration error while the iterator advances (an s3:// url
        // without -objectstoreS3Endpoint is reported as IllegalStateException, deliberately fatal)
        Iterator<RetrievedContent> failingInput = new Iterator<RetrievedContent>() {
            @Override
            public boolean hasNext() {
                return true;
            }

            @Override
            public RetrievedContent next() {
                throw new IllegalStateException("Got S3 link but no S3 endpoint was specified");
            }
        };
        MetadataExtractorJob.ExtractionPartitionIterator iterator =
                new MetadataExtractorJob.ExtractionPartitionIterator(failingInput,
                        new MetadataExtractorJob.Params());

        // when/then: the failure must abort the task instead of being swallowed as a per-record error,
        // otherwise the job succeeds with no outputs, no faults and no retrieval counters at all
        IllegalStateException exception = assertThrows(IllegalStateException.class, iterator::hasNext);
        assertEquals("Got S3 link but no S3 endpoint was specified", exception.getMessage());
    }

    @Test
    public void shouldSkipUnexpectedFailuresWithoutIdBeforeEmittingTrailer() {
        DocumentContent failingContent = mock(DocumentContent.class);
        when(failingContent.getId()).thenReturn("doc-failure");
        when(failingContent.getPdf()).thenThrow(new IllegalStateException("unexpected failure"));
        List<RetrievedContent> input = Arrays.asList(
                RetrievedContent.correct(new DocumentContent()),
                RetrievedContent.correct(new DocumentContent()),
                RetrievedContent.correct(content("doc-1", "not a pdf")),
                RetrievedContent.correct(failingContent),
                RetrievedContent.correct(new DocumentContent()),
                RetrievedContent.correct(new DocumentContent()),
                RetrievedContent.correct(content("doc-2", "not a pdf")),
                RetrievedContent.correct(new DocumentContent()),
                RetrievedContent.skipped(RetrievalOutcome.SIZE_INVALID));
        MetadataExtractorJob.ExtractionPartitionIterator iterator =
                new MetadataExtractorJob.ExtractionPartitionIterator(input.iterator(), new MetadataExtractorJob.Params());

        for (int i = 0; i < 3; i++) {
            assertTrue(iterator.hasNext());
            assertTrue(iterator.hasNext());
            MetadataExtractorJob.ExtractionCounts counts = MetadataExtractorJob.ExtractionRecord
                    .countPerPartition(Collections.singletonList(iterator.next()).iterator()).next();
            assertEquals(1, counts.meta);
            assertEquals(1, counts.fault);
            assertEquals(i == 1 ? 0 : 1, counts.invalidPdfHeader);
            assertEquals(0, counts.retrievalCounters.total());
        }

        assertTrue(iterator.hasNext());
        MetadataExtractorJob.ExtractionCounts trailer = MetadataExtractorJob.ExtractionRecord
                .countPerPartition(Collections.singletonList(iterator.next()).iterator()).next();
        assertEquals(0, trailer.meta);
        assertEquals(0, trailer.fault);
        assertEquals(8, trailer.retrievalCounters.getCorrect());
        assertEquals(1, trailer.retrievalCounters.getSizeInvalid());
        assertEquals(9, trailer.retrievalCounters.total());
        assertFalse(iterator.hasNext());
        assertThrows(NoSuchElementException.class, iterator::next);
    }

    private static DocumentContent content(String id, String payload) {
        return DocumentContent.newBuilder()
                .setId(id)
                .setPdf(ByteBuffer.wrap(payload.getBytes(StandardCharsets.UTF_8)))
                .build();
    }
}
