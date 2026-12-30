package eu.dnetlib.iis.wf.metadataextraction.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.wf.importer.content.ContentRetrievalSparkSupport;
import eu.dnetlib.iis.wf.metadataextraction.MetadataExtractorJob;

/**
 * Tests for the mode-aware zero report of {@link MetadataExtractionCacheChainJob}, used when nothing
 * is processed (empty input, everything cached, extraction disabled).
 *
 * <p>The report of such a run has to carry the keys of the <i>selected</i> mode: a PMC run reporting
 * PDF keys leaves the PMC counters absent from the merged report and consumers cannot tell "no data"
 * from zero.</p>
 */
public class MetadataExtractionCacheChainJobTest {

    @Test
    public void shouldReportPdfKeysForZeroPdfRun() {
        // given
        MetadataExtractionCacheChainJob.Params params = new MetadataExtractionCacheChainJob.Params();

        // when
        Map<String, String> values = toValues(MetadataExtractionCacheChainJob.zeroReports(params));

        // then: 4 extraction counters with the fixed PDF prefix + 4 retrieval counters
        assertEquals(8, values.size());
        assertEquals("0", values.get(MetadataExtractorJob.REPORT_KEY_PROCESSED_DOC_METADATA));
        assertEquals("0", values.get(MetadataExtractorJob.REPORT_KEY_PROCESSED_FAULT_TOTAL));
        assertEquals("0", values.get(MetadataExtractorJob.REPORT_KEY_PROCESSED_TRANSIENT_ERROR));
        assertEquals("0", values.get(MetadataExtractorJob.REPORT_KEY_PROCESSED_FAULT_INVALID_PDF));
        assertEquals("0", values.get("import.contents.pdf.correct"));
        assertEquals("0", values.get("import.contents.pdf.invalid.sizeExceeded"));
        assertEquals("0", values.get("import.contents.pdf.invalid.sizeInvalid"));
        assertEquals("0", values.get("import.contents.pdf.invalid.unavailable"));
    }

    @Test
    public void shouldReportPmcKeysForZeroPmcRun() {
        // given
        MetadataExtractionCacheChainJob.Params params = new MetadataExtractionCacheChainJob.Params();
        params.extractionMode = "pmc";
        params.contentReportPropertiesPrefix = "import.contents.jats";
        params.reportPropertiesPrefix = "import.ingestPmc";

        // when
        Map<String, String> values = toValues(MetadataExtractionCacheChainJob.zeroReports(params));

        // then: 4 retrieval counters + 2 ingestion counters, none of the PDF ones
        assertEquals(6, values.size());
        assertEquals("0", values.get("import.contents.jats.correct"));
        assertEquals("0", values.get("import.contents.jats.invalid.sizeInvalid"));
        assertEquals("0", values.get("import.ingestPmc.processed.docMetadata"));
        assertEquals("0", values.get("import.ingestPmc.processed.fault"));
        assertFalse(values.containsKey(MetadataExtractorJob.REPORT_KEY_PROCESSED_DOC_METADATA));
        assertFalse(values.containsKey("import.contents.pdf.correct"));
    }

    @Test
    public void shouldPassRetrievalOptionsToSharedImporterParameters() {
        MetadataExtractionCacheChainJob.Params params = new MetadataExtractionCacheChainJob.Params();
        params.maxFileSizeMb = "7";
        params.contentConnectionTimeout = 123;
        params.contentReadTimeout = 456;
        params.objectstoreS3Endpoint = "endpoint";
        params.objectstoreS3KeystoreLocation = "keystore";

        ContentRetrievalSparkSupport.Params importParams = params.toImportParams();

        assertEquals("7", importParams.maxFileSizeMb);
        assertEquals(123, importParams.contentConnectionTimeout);
        assertEquals(456, importParams.contentReadTimeout);
        assertEquals("endpoint", importParams.objectstoreS3Endpoint);
        assertEquals("keystore", importParams.objectstoreS3KeystoreLocation);
    }

    private static Map<String, String> toValues(List<ReportEntry> entries) {
        Map<String, String> values = new HashMap<>();
        for (ReportEntry entry : entries) {
            values.put(entry.getKey().toString(), entry.getValue().toString());
        }
        return values;
    }
}
