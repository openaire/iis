package eu.dnetlib.iis.wf.importer.content;

import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

import org.apache.hadoop.conf.Configuration;
import org.apache.log4j.Logger;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;

import eu.dnetlib.iis.common.java.io.HdfsUtils;
import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.common.spark.JavaSparkContextFactory;
import eu.dnetlib.iis.importer.auxiliary.schemas.DocumentContentUrl;
import eu.dnetlib.iis.importer.schemas.DocumentContent;
import pl.edu.icm.sparkutils.avro.SparkAvroLoader;
import pl.edu.icm.sparkutils.avro.SparkAvroSaver;

/**
 *
 * <p>Retrieves content bytes for every {@link DocumentContentUrl} record producing a
 * {@link DocumentContent} datastore. 
 *
 * <p>Content is retrieved from the object store via
 * {@link ObjectStoreContentProviderUtils#getContentFromURL(String, ContentRetrievalContext)}, so
 * the S3 endpoint and credentials are resolved by relying on the 
 * {@code hadoop.security.credential.provider.path} mechanism.</p>
 *
 * <p>Records whose content can not be retrieved (declared or actual size not greater than 0,
 * declared size above {@code -maxFileSizeMb}, or a failed download) are emitted as skipped
 * {@link RetrievedContent} records carrying the reason instead of vanishing silently, so the
 * consumer can count them exactly.</p>
 */
public class DocumentContentUrlBasedImporterJob {

    private static final Logger log = Logger.getLogger(DocumentContentUrlBasedImporterJob.class);

    private static final SparkAvroLoader avroLoader = new SparkAvroLoader();
    private static final SparkAvroSaver avroSaver = new SparkAvroSaver();

    public static final String REPORT_KEY_CORRECT = "import.contents.pdf.correct";
    public static final String REPORT_KEY_INVALID_SIZE_EXCEEDED = "import.contents.pdf.invalid.sizeExceeded";
    public static final String REPORT_KEY_INVALID_SIZE = "import.contents.pdf.invalid.sizeInvalid";
    public static final String REPORT_KEY_INVALID_UNAVAILABLE = "import.contents.pdf.invalid.unavailable";

    private DocumentContentUrlBasedImporterJob() {
    }

    //------------------------ LOGIC --------------------------

    /**
     * Reusable in-process entry point: retrieves the content of every given
     * {@link DocumentContentUrl}, producing exactly one {@link RetrievedContent} per input record --
     * the content when the retrieval succeeded, the skip reason otherwise.
     *
     * <p>The returned RDD is NOT materialized and is not cached, so the caller is responsible for
     * triggering exactly one action (any additional action would re-download every content).
     * Retrieval counters are deliberately not tracked here: they are derived from the
     * {@link RetrievalOutcome}s by the single consumer, in the same job that consumes the content
     * (see {@link RetrievalCounters}). This is what {@code MetadataExtractionCacheChainJob} uses to
     * fetch the bytes of the not-yet-cached documents only, instead of importing the whole object
     * store subset up front.</p>
     */
    public static JavaRDD<RetrievedContent> importContent(JavaSparkContext sc,
            JavaRDD<DocumentContentUrl> input, Params params) {
        return importContent(sc, input, (ContentRetrievalSparkSupport.Params) params);
    }

    public static JavaRDD<RetrievedContent> importContent(JavaSparkContext sc,
            JavaRDD<DocumentContentUrl> input, ContentRetrievalSparkSupport.Params params) {
        ContentRetrievalSparkSupport.prepareHadoopConfiguration(sc, params);
        return input.mapPartitions(partition -> new ContentRetrievalIterator(partition, params));
    }

    /** Report key prefix of the content importer (PDF path). */
    public static final String DEFAULT_REPORT_PREFIX = "import.contents.pdf";

    /** Builds the report entries for the given counters, using {@link #DEFAULT_REPORT_PREFIX}. */
    public static List<ReportEntry> reportEntries(RetrievalCounters counters) {
        return reportEntries(counters, DEFAULT_REPORT_PREFIX);
    }

    /**
     * Builds the report entries for the given counters using the given key prefix, so the same
     * importer can report as {@code import.contents.pdf} (default) or another namespace when reused
     * elsewhere. The counters must be aggregated from the {@link RetrievalOutcome}s the consumer
     * processed -- never from a global incremented while the retrieval was running.
     */
    public static List<ReportEntry> reportEntries(RetrievalCounters counters, String prefix) {
        return ContentRetrievalSparkSupport.reportEntries(counters, prefix);
    }

    public static void main(String[] args) throws Exception {
        Params params = new Params();
        new JCommander(params).parse(args);

        try (JavaSparkContext sc = JavaSparkContextFactory.withConfAndKryo(new SparkConf())) {
            Configuration hadoopConf = sc.hadoopConfiguration();

            HdfsUtils.remove(hadoopConf, params.output);

            JavaRDD<DocumentContentUrl> input = avroLoader.loadJavaRDD(sc, params.input, DocumentContentUrl.class);

            JavaRDD<RetrievedContent> retrieved = importContent(sc, input, params);

            // The content is downloaded HERE, exactly once: saveJavaRDD() is the only action
            // (saveAsNewAPIHadoopFile). Do not add a count()/collect() before it -- the RDD is not
            // persisted, so every extra action would re-download every PDF from the object store.
            //
            // No retrieval report is written from this entry point: deriving the counters requires a
            // second action over the outcomes, and this CLI has none to spare. The counters are
            // reported where the retrieval is used as a library (the cache chain job), which is the
            // only caller left now that the in-process chain replaced the standalone step.
            avroSaver.saveJavaRDD(retrieved.filter(RetrievedContent::isCorrect).map(r -> r.content),
                    DocumentContent.SCHEMA$, params.output);
        }
    }

    //------------------------ PRIVATE --------------------------

    /**
     * Per-partition content retrieval iterator producing exactly one {@link RetrievedContent} per
     * input url: the content on success, the skip reason otherwise. Nothing is counted here -- the
     * outcome IS the data, so the single consumer can count it exactly. Content bytes are still
     * fetched lazily, one record at a time.
     */
    static class ContentRetrievalIterator implements Iterator<RetrievedContent> {

        private final Iterator<DocumentContentUrl> urls;
        private final transient ContentRetrievalContext contentRetrievalContext;

        ContentRetrievalIterator(Iterator<DocumentContentUrl> partition, ContentRetrievalSparkSupport.Params params) {
            this.urls = partition;
            // the S3 client held by the context is not serializable -> instantiate lazily inside the task
            this.contentRetrievalContext = ContentRetrievalSparkSupport.createRetrievalContext(params);
        }

        @Override
        public boolean hasNext() {
            return urls.hasNext();
        }

        @Override
        public RetrievedContent next() {
            if (!urls.hasNext()) {
                throw new NoSuchElementException();
            }
            return process(urls.next());
        }

        private RetrievedContent process(DocumentContentUrl docUrl) {
            if (docUrl.getContentSizeKB() <= 0) {
                log.warn("content " + docUrl.getId() + " discarded for location: " + docUrl.getUrl()
                        + " and size [kB]: " + docUrl.getContentSizeKB()
                        + ", size is expected to be greater than 0!");
                return RetrievedContent.skipped(RetrievalOutcome.SIZE_INVALID);
            }
            if (docUrl.getContentSizeKB() > contentRetrievalContext.getMaxFileSizeKB()) {
                log.info("content " + docUrl.getId() + " discarded for location: " + docUrl.getUrl()
                        + " and size [kB]: " + docUrl.getContentSizeKB() + ", size limit: "
                        + contentRetrievalContext.getMaxFileSizeKB() + " exceeded!");
                return RetrievedContent.skipped(RetrievalOutcome.SIZE_EXCEEDED);
            }

            long startTime = System.currentTimeMillis();
            log.info("starting content retrieval for id: " + docUrl.getId() + ", location: " + docUrl.getUrl()
                    + " and size [kB]: " + docUrl.getContentSizeKB());
            try {
                byte[] content = ObjectStoreContentProviderUtils.getContentFromURL(docUrl.getUrl().toString(),
                        contentRetrievalContext);
                log.info("content retrieval for id: " + docUrl.getId() + " took: "
                        + (System.currentTimeMillis() - startTime) + " ms");
                return RetrievedContent.correct(DocumentContent.newBuilder()
                        .setId(docUrl.getId())
                        .setPdf(ByteBuffer.wrap(content))
                        .build());
            } catch (S3EndpointNotFoundException e) {
                throw new IllegalStateException("Got S3 link: " + docUrl.getUrl()
                        + " but no S3 endpoint was specified in job configuration!", e);
            } catch (InvalidSizeException e) {
                log.warn("content " + docUrl.getId() + " discarded for location: " + docUrl.getUrl()
                        + ", real size is expected to be greater than 0!");
                return RetrievedContent.skipped(RetrievalOutcome.SIZE_INVALID);
            } catch (Exception e) {
                // Parity with DocumentContentUrlBasedImporterMapper, which catches Exception here:
                // ANY retrieval failure is counted as unavailable and must not fail the job.
                // This is load bearing -- AmazonS3Exception (NoSuchKey for a dead link, 403,
                // throttling, ...) is a RuntimeException, so catching only IOException would let it
                // escape and abort the whole stage on the first missing object in the store.
                log.error("unexpected exception occured while obtaining content " + docUrl.getId()
                        + " for location: " + docUrl.getUrl(), e);
                return RetrievedContent.skipped(RetrievalOutcome.UNAVAILABLE);
            }
        }
    }

    //------------------------ PARAMETERS --------------------------

    @Parameters(separators = "=")
    public static class Params extends ContentRetrievalSparkSupport.Params {

        private static final long serialVersionUID = 1L;

        @Parameter(names = "-input", required = true)
        public String input;

        @Parameter(names = "-output", required = true)
        public String output;

    }
}
