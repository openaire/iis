package eu.dnetlib.iis.wf.metadataextraction.pmc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;

import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import eu.dnetlib.iis.audit.schemas.Fault;
import eu.dnetlib.iis.common.spark.TestWithSharedSparkSession;
import eu.dnetlib.iis.metadataextraction.schemas.DocumentText;
import eu.dnetlib.iis.wf.importer.content.RetrievalOutcome;
import eu.dnetlib.iis.wf.importer.content.RetrievedText;

/**
 * Tests for {@link PmcMetadataIngesterJob}: the counters must describe exactly what the job
 * handled, and the retrieval counters must be derived from the {@link RetrievedText} records
 * (the skip reasons) rather than from Spark accumulators.
 */
public class PmcMetadataIngesterJobTest extends TestWithSharedSparkSession {

    private JavaSparkContext sc;

    @BeforeEach
    public void beforeEach() {
        super.beforeEach();
        sc = JavaSparkContext.fromSparkContext(spark().sparkContext());
    }

    @Test
    public void shouldCountOutcomesExactlyAndKeepTrailersOutOfOutputs() {
        // given: a record that fails the JATS parse, a blank one, an excluded one and two records
        // whose retrieval was skipped -- no object store involved, the outcomes are supplied as data
        List<RetrievedText> input = Arrays.asList(
                RetrievedText.correct(text("pmc-faulted", "<article><broken>")),
                RetrievedText.correct(text("pmc-blank", "   ")),
                RetrievedText.correct(text("pmc-excluded", "<article/>")),
                RetrievedText.skipped(RetrievalOutcome.SIZE_EXCEEDED),
                RetrievedText.skipped(RetrievalOutcome.UNAVAILABLE));

        PmcMetadataIngesterJob.Params params = new PmcMetadataIngesterJob.Params();
        params.excludedIds = "pmc-excluded";

        // when
        PmcMetadataIngesterJob.IngestResult result =
                PmcMetadataIngesterJob.ingest(sc.parallelize(input, 2), params);

        // then: ingestion counters
        // the faulted record still yields an empty marker record, so it is not retried later
        assertEquals(1, result.metaCount);
        assertEquals(1, result.faultCount);

        // and: retrieval counters, including the records that produced no output at all
        assertEquals(3, result.retrievalCounters.getCorrect());
        assertEquals(1, result.retrievalCounters.getSizeExceeded());
        assertEquals(1, result.retrievalCounters.getUnavailable());
        assertEquals(5, result.retrievalCounters.total());

        // and: outputs hold one record each, no trailer leaked into them
        List<eu.dnetlib.iis.ingest.pmc.metadata.schemas.ExtractedDocumentMetadata> metaRecords =
                result.meta.collect();
        assertEquals(1, metaRecords.size());
        assertEquals("pmc-faulted", metaRecords.get(0).getId().toString());
        assertEquals("", metaRecords.get(0).getText().toString());

        List<Fault> faults = result.fault.collect();
        assertEquals(1, faults.size());
        // the source xml is preserved in the fault, exactly like the MapReduce mapper does
        assertNotNull(faults.get(0).getSupplementaryData().get(PmcMetadataIngesterJob.FAULT_TEXT));
    }

    @Test
    public void shouldNotReportOutputsForSkippedRetrievals() {
        // given
        List<RetrievedText> input = Arrays.asList(
                RetrievedText.skipped(RetrievalOutcome.SIZE_INVALID),
                RetrievedText.skipped(RetrievalOutcome.SIZE_EXCEEDED));

        // when
        PmcMetadataIngesterJob.IngestResult result =
                PmcMetadataIngesterJob.ingest(sc.parallelize(input, 2), new PmcMetadataIngesterJob.Params());

        // then
        assertEquals(0, result.metaCount);
        assertEquals(0, result.faultCount);
        assertTrue(result.meta.collect().isEmpty());
        assertTrue(result.fault.collect().isEmpty());
        assertEquals(1, result.retrievalCounters.getSizeInvalid());
        assertEquals(1, result.retrievalCounters.getSizeExceeded());
        assertEquals(0, result.retrievalCounters.getCorrect());
    }

    private static DocumentText text(String id, String content) {
        return DocumentText.newBuilder()
                .setId(id)
                .setText(content)
                .build();
    }
}
