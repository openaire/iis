package eu.dnetlib.iis.wf.importer.content;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

import org.apache.log4j.Logger;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import com.google.common.collect.Lists;

import eu.dnetlib.iis.common.report.ReportEntryFactory;
import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.importer.auxiliary.schemas.DocumentContentUrl;
import eu.dnetlib.iis.metadataextraction.schemas.DocumentText;
import pl.edu.icm.sparkutils.avro.SparkAvroSaver;

/**
 * Spark port of {@link DocumentTextUrlBasedImporterMapper}.
 *
 * <p>Retrieves the text content referenced by every {@link DocumentContentUrl} (for the PMC/JATS
 * path this is the XML record itself) and decodes it into a {@link DocumentText} datastore. This is
 * the counterpart of {@link DocumentContentUrlBasedImporterJob} for the XML ingestion workflow:</p>
 *
 * <pre>
 *   PDF path : DocumentContentUrl -> DocumentContent (bytes)  -> Grobid/CERMINE extraction
 *   PMC path : DocumentContentUrl -> DocumentText    (chars)  -> JATS ingestion
 * </pre>
 *
 * <p>The retrieval machinery (object store endpoint, credentials, size limits, failure handling) is
 * the shared one: the {@link ContentRetrievalContext} factory and the parameter object are taken
 * from {@link DocumentContentUrlBasedImporterJob}, so both importers behave identically. As in the
 * MapReduce mapper, every retrieval failure other than a missing S3 endpoint is counted as
 * "unavailable" and does not fail the job.</p>
 */
public class DocumentTextUrlBasedImporterJob {

    private static final Logger log = Logger.getLogger(DocumentTextUrlBasedImporterJob.class);

    private static final SparkAvroSaver avroSaver = new SparkAvroSaver();

    /** Report key prefix of the PMC/JATS importer; the PDF one is {@code import.contents.pdf}. */
    public static final String DEFAULT_REPORT_PREFIX = "import.contents.jats";

    //------------------------ LOGIC --------------------------

    /**
     * Retrieves the text content of the given urls, producing exactly one {@link RetrievedText} per
     * input record -- the text when retrieval succeeded, the skip reason otherwise.
     *
     * <p>The returned RDD is not persisted and must be consumed by exactly one action. Retrieval
     * counters are derived from the {@link RetrievalOutcome}s by that single consumer (see
     * {@link RetrievalCounters}), never from a global incremented while the retrieval was running.</p>
     */
    public static JavaRDD<RetrievedText> importText(JavaSparkContext sc, JavaRDD<DocumentContentUrl> input,
            DocumentContentUrlBasedImporterJob.Params params) {
        if (params.hadoopConf == null) {
            params.hadoopConf = DocumentContentUrlBasedImporterJob.toMap(sc.hadoopConfiguration());
        }
        return input.mapPartitions(partition -> new TextRetrievalIterator(partition, params));
    }

    /**
     * Builds the report entries for the given counters.
     *
     * @param prefix report key prefix, e.g. {@code import.contents.jats} for the PMC path
     */
    public static List<ReportEntry> reportEntries(RetrievalCounters counters, String prefix) {
        return Lists.newArrayList(
                ReportEntryFactory.createCounterReportEntry(prefix + ".correct",
                        counters.getCorrect()),
                ReportEntryFactory.createCounterReportEntry(prefix + ".invalid.sizeExceeded",
                        counters.getSizeExceeded()),
                ReportEntryFactory.createCounterReportEntry(prefix + ".invalid.sizeInvalid",
                        counters.getSizeInvalid()),
                ReportEntryFactory.createCounterReportEntry(prefix + ".invalid.unavailable",
                        counters.getUnavailable()));
    }

    /** Persists the retrieved text, skipping the records whose retrieval was not successful. */
    public static void save(JavaSparkContext sc, JavaRDD<RetrievedText> retrieved, String output) {
        avroSaver.saveJavaRDD(retrieved.filter(RetrievedText::isCorrect).map(r -> r.text),
                DocumentText.SCHEMA$, output);
    }

    //------------------------ PRIVATE --------------------------

    /**
     * Per-partition retrieval iterator producing exactly one {@link RetrievedText} per input url:
     * the text on success, the skip reason otherwise. Nothing is counted here -- the outcome IS the
     * data, so the single consumer can count it exactly. The text of a single record is still
     * fetched lazily.
     */
    static class TextRetrievalIterator implements Iterator<RetrievedText> {

        private final Iterator<DocumentContentUrl> urls;
        private final transient ContentRetrievalContext contentRetrievalContext;

        TextRetrievalIterator(Iterator<DocumentContentUrl> partition,
                DocumentContentUrlBasedImporterJob.Params params) {
            this.urls = partition;
            // the S3 client held by the context is not serializable -> instantiate inside the task
            this.contentRetrievalContext = DocumentContentUrlBasedImporterJob.createRetrievalContext(params);
        }

        @Override
        public boolean hasNext() {
            return urls.hasNext();
        }

        @Override
        public RetrievedText next() {
            if (!urls.hasNext()) {
                throw new NoSuchElementException();
            }
            return process(urls.next());
        }

        private RetrievedText process(DocumentContentUrl docUrl) {
            if (docUrl.getContentSizeKB() <= 0) {
                log.warn("content " + docUrl.getId() + " discarded for location: " + docUrl.getUrl()
                        + " and size [kB]: " + docUrl.getContentSizeKB()
                        + ", size is expected to be greater than 0!");
                return RetrievedText.skipped(RetrievalOutcome.SIZE_INVALID);
            }
            if (docUrl.getContentSizeKB() > contentRetrievalContext.getMaxFileSizeKB()) {
                log.warn("skipping processing for id " + docUrl.getId() + " due to max file size limit="
                        + contentRetrievalContext.getMaxFileSizeKB() + " KB exceeded: "
                        + docUrl.getContentSizeKB() + " KB");
                return RetrievedText.skipped(RetrievalOutcome.SIZE_EXCEEDED);
            }

            long startTime = System.currentTimeMillis();
            log.info("starting text content retrieval for id: " + docUrl.getId() + ", location: "
                    + docUrl.getUrl() + " and size [kB]: " + docUrl.getContentSizeKB());
            try {
                byte[] content = ObjectStoreContentProviderUtils.getContentFromURL(
                        docUrl.getUrl().toString(), contentRetrievalContext);
                log.info("text content retrieval for id: " + docUrl.getId() + " took: "
                        + (System.currentTimeMillis() - startTime) + " ms");
                return RetrievedText.correct(DocumentText.newBuilder()
                        .setId(docUrl.getId())
                        .setText(new String(content, ObjectStoreContentProviderUtils.defaultEncoding))
                        .build());
            } catch (S3EndpointNotFoundException e) {
                throw new IllegalStateException("Got S3 link: " + docUrl.getUrl()
                        + " but no S3 endpoint was specified in job configuration!", e);
            } catch (InvalidSizeException e) {
                log.warn("content " + docUrl.getId() + " discarded for location: " + docUrl.getUrl()
                        + ", real size is expected to be greater than 0!");
                return RetrievedText.skipped(RetrievalOutcome.SIZE_INVALID);
            } catch (Exception e) {
                // parity with DocumentTextUrlBasedImporterMapper: any retrieval failure is counted
                // as unavailable and must not fail the job
                log.error("unexpected exception occured while obtaining content " + docUrl.getId()
                        + " for location: " + docUrl.getUrl(), e);
                return RetrievedText.skipped(RetrievalOutcome.UNAVAILABLE);
            }
        }
    }
}
