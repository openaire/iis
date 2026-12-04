package eu.dnetlib.iis.wf.metadataextraction.pmc;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;
import org.apache.log4j.Logger;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.storage.StorageLevel;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;
import com.google.common.collect.Lists;

import eu.dnetlib.iis.audit.schemas.Fault;
import eu.dnetlib.iis.common.fault.FaultUtils;
import eu.dnetlib.iis.common.java.io.HdfsUtils;
import eu.dnetlib.iis.common.report.ReportEntryFactory;
import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.metadataextraction.schemas.DocumentText;
import eu.dnetlib.iis.wf.importer.content.RetrievalCounters;
import eu.dnetlib.iis.wf.importer.content.RetrievedText;
import eu.dnetlib.iis.wf.ingest.pmc.metadata.JatsXmlHandler;
import eu.dnetlib.iis.wf.ingest.pmc.metadata.MetadataImporter;
import pl.edu.icm.sparkutils.avro.SparkAvroLoader;
import pl.edu.icm.sparkutils.avro.SparkAvroSaver;

/**
 * Spark port of {@link MetadataImporter} (the MapReduce mapper of the
 * {@code ingest/pmc/metadata} Oozie workflow).
 *
 * <p>Turns JATS/PMC XML records into PMC {@link eu.dnetlib.iis.ingest.pmc.metadata.schemas.
 * ExtractedDocumentMetadata} records plus faults. The parsing itself is reused from the original
 * mapper ({@link MetadataImporter#extractText}, {@link MetadataImporter#extractMetadata},
 * {@link JatsXmlHandler}), so this class only provides the Spark execution wrapper -- the same
 * relationship {@code MetadataExtractorJob} has with {@code MetadataExtractorMapper}.</p>
 *
 * <p>Failure semantics match the MapReduce mapper exactly: a record that cannot be parsed produces
 * an empty metadata record (required fields filled) AND a fault carrying the source XML under the
 * {@code text} key, so the record is never retried by later runs.</p>
 */
public class PmcMetadataIngesterJob {

    private static final Logger log = Logger.getLogger(PmcMetadataIngesterJob.class);

    private static final SparkAvroLoader avroLoader = new SparkAvroLoader();
    private static final SparkAvroSaver avroSaver = new SparkAvroSaver();

    /** Report key prefix used by the Oozie {@code ingest/pmc/metadata} workflow. */
    public static final String DEFAULT_REPORT_PREFIX = "import.ingestPmc";

    public static final String FAULT_TEXT = MetadataImporter.FAULT_TEXT;

    private PmcMetadataIngesterJob() {
    }

    //------------------------ LOGIC --------------------------

    /**
     * Ingests the given {@link DocumentText} records. The intermediate records are persisted on disk
     * so both outputs (meta and fault) are produced from a single JATS parse per document; the
     * counters are valid only after an action has run.
     */
    public static IngestResult ingest(JavaRDD<RetrievedText> input, Params params) {
        JavaRDD<IngestRecord> records = input
                .mapPartitions(partition -> new IngestPartitionIterator(partition, params));
        // both outputs are derived from these records: persist them on disk so the JATS parsing runs
        // once. DISK_ONLY for the same reason as in MetadataExtractorJob: an IngestRecord carries the
        // parsed metadata (and, for a faulted record, the source XML in the fault text), which is far
        // cheaper to keep serialized on disk than to hold as deserialized objects in the storage
        // region -- a failed partition would otherwise mean re-parsing (and re-reading the content).
        records.persist(StorageLevel.DISK_ONLY());

        // one record per parsed document: either meta, or meta+fault for a failed one
        JavaRDD<eu.dnetlib.iis.ingest.pmc.metadata.schemas.ExtractedDocumentMetadata> meta = records
                .filter(record -> record.meta != null)
                .map(record -> record.meta);
        JavaRDD<Fault> fault = records
                .filter(record -> record.fault != null)
                .map(record -> record.fault);

        // Exact counters: the numbers are the RESULT of one job over the persisted records (one
        // IngestCounts per partition), not accumulator updates performed inside the mapPartitions
        // transformation -- those are re-applied by every task retry, which is precisely how a
        // failed JATS parse (the case a fault counter is meant to measure) could inflate the report.
        // The same pass materializes the persistence above, so it costs no extra scan. The retrieval
        // counters of the content stage arrive the same way, carried by a trailer record per
        // partition, because this job is the single consumer of that stage.
        RetrievalCounters retrievalCounters = new RetrievalCounters();
        long metaCount = 0;
        long faultCount = 0;
        for (IngestCounts counts : records.mapPartitions(IngestRecord::countPerPartition).collect()) {
            metaCount += counts.meta;
            faultCount += counts.fault;
            retrievalCounters.add(counts.retrievalCounters);
        }

        return new IngestResult(meta, fault, metaCount, faultCount, retrievalCounters);
    }

    /**
     * Convenience entry point for callers that already hold plain {@link DocumentText} records (the
     * standalone CLI, which reads a text datastore): every record counts as a successful retrieval,
     * since no retrieval happens here.
     */
    public static IngestResult ingestText(JavaRDD<DocumentText> input, Params params) {
        return ingest(input.map(RetrievedText::correct), params);
    }

    /** Report entries of a completed ingestion. */
    public static List<ReportEntry> reportEntries(IngestResult result, String prefix) {
        return reportEntries(result.metaCount, result.faultCount, prefix);
    }

    /**
     * Report entries for the given counters, so a caller can report the same keys for a run that
     * produced nothing (zeroes) as for a run that produced records.
     */
    public static List<ReportEntry> reportEntries(long metaCount, long faultCount, String prefix) {
        return Lists.newArrayList(
                ReportEntryFactory.createCounterReportEntry(prefix + ".processed.docMetadata",
                        metaCount),
                ReportEntryFactory.createCounterReportEntry(prefix + ".processed.fault",
                        faultCount));
    }

    public static void main(String[] args) throws Exception {
        Params params = new Params();
        new JCommander(params).parse(args);

        try (JavaSparkContext sc = eu.dnetlib.iis.common.spark.JavaSparkContextFactory
                .withConfAndKryo(new org.apache.spark.SparkConf())) {

            HdfsUtils.remove(sc.hadoopConfiguration(), params.outputRoot);
            HdfsUtils.remove(sc.hadoopConfiguration(), params.outputReportRootPath + 
                    "/" + params.outputReportRelativePath);

            JavaRDD<DocumentText> input = avroLoader.loadJavaRDD(sc, params.input, DocumentText.class);
            IngestResult result = ingestText(input, params);

            avroSaver.saveJavaRDD(result.meta,
                    eu.dnetlib.iis.ingest.pmc.metadata.schemas.ExtractedDocumentMetadata.SCHEMA$,
                    params.outputRoot + "/" + params.outputNameMeta);
            avroSaver.saveJavaRDD(result.fault, Fault.SCHEMA$,
                    params.outputRoot + "/" + params.outputNameFault);

            avroSaver.saveJavaRDD(sc.parallelize(reportEntries(result, params.reportPropertiesPrefix))
                    .repartition(1), ReportEntry.SCHEMA$,
                    params.outputReportRootPath + "/" + params.outputReportRelativePath);
        }
    }

    //------------------------ PRIVATE --------------------------

    /** Meta and/or fault produced for a single input record. */
    static final class IngestRecord implements Serializable {

        private static final long serialVersionUID = 1L;

        final eu.dnetlib.iis.ingest.pmc.metadata.schemas.ExtractedDocumentMetadata meta;
        final Fault fault;
        /**
         * Set only on the trailer record of a partition: the retrieval counters observed while that
         * partition was processed. {@code meta} and {@code fault} are null on such a record.
         */
        final RetrievalCounters retrievalCounters;

        IngestRecord(eu.dnetlib.iis.ingest.pmc.metadata.schemas.ExtractedDocumentMetadata meta,
                Fault fault) {
            this(meta, fault, null);
        }

        private IngestRecord(eu.dnetlib.iis.ingest.pmc.metadata.schemas.ExtractedDocumentMetadata meta,
                Fault fault, RetrievalCounters retrievalCounters) {
            this.meta = meta;
            this.fault = fault;
            this.retrievalCounters = retrievalCounters;
        }

        /** The trailer emitted once per partition: how the content stage ended for every input record. */
        static IngestRecord ofRetrievalCounters(RetrievalCounters retrievalCounters) {
            return new IngestRecord(null, null, retrievalCounters);
        }

        /**
         * Counts the outcomes of a whole partition, returning them as a single element so the totals
         * become the job's result (exact under retries and speculation) instead of accumulator
         * updates made inside a transformation.
         */
        static Iterator<IngestCounts> countPerPartition(Iterator<IngestRecord> partition) {
            long meta = 0;
            long fault = 0;
            RetrievalCounters retrievalCounters = new RetrievalCounters();
            while (partition.hasNext()) {
                IngestRecord record = partition.next();
                if (record.retrievalCounters != null) {
                    retrievalCounters.add(record.retrievalCounters);
                    continue;
                }
                if (record.meta != null) {
                    meta++;
                }
                if (record.fault != null) {
                    fault++;
                }
            }
            return Collections.singletonList(new IngestCounts(meta, fault, retrievalCounters)).iterator();
        }
    }

    /** Per-partition outcome of a counting pass over {@link IngestRecord}s. */
    static final class IngestCounts implements Serializable {

        private static final long serialVersionUID = 1L;

        final long meta;
        final long fault;
        final RetrievalCounters retrievalCounters;

        IngestCounts(long meta, long fault, RetrievalCounters retrievalCounters) {
            this.meta = meta;
            this.fault = fault;
            this.retrievalCounters = retrievalCounters;
        }
    }

    /**
     * Per-partition ingestion iterator. It is the single consumer of the text retrieval stage, so it
     * counts the retrieval outcomes (reporting them through a trailer record per partition) and parses
     * every successfully retrieved document. Records excluded by id or carrying blank text are skipped
     * silently, exactly like the MapReduce mapper.
     */
    static class IngestPartitionIterator implements Iterator<IngestRecord> {

        private final Iterator<RetrievedText> input;
        private final Set<String> excludedIds;
        private final org.jdom.Namespace oaiNamespace;
        private final RetrievalCounters retrievalCounters = new RetrievalCounters();

        private IngestRecord next;
        private boolean trailerEmitted;

        IngestPartitionIterator(Iterator<RetrievedText> partition, Params params) {
            this.input = partition;
            this.excludedIds = params.excludedIds();
            this.oaiNamespace = params.oaiNamespace();
        }

        @Override
        public boolean hasNext() {
            if (next == null) {
                next = fetchNext();
                if (next == null && !trailerEmitted) {
                    // one trailer per partition: the retrieval counters observed by this task
                    trailerEmitted = true;
                    next = IngestRecord.ofRetrievalCounters(retrievalCounters);
                }
            }
            return next != null;
        }

        @Override
        public IngestRecord next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            IngestRecord result = next;
            next = null;
            return result;
        }

        private IngestRecord fetchNext() {
            while (input.hasNext()) {
                IngestRecord record = process(input.next());
                if (record != null) {
                    return record;
                }
            }
            return null;
        }

        private IngestRecord process(RetrievedText retrieved) {
            // counted here, as data: this iterator is the only consumer of the retrieval stage
            retrievalCounters.record(retrieved.outcome);
            if (!retrieved.isCorrect()) {
                // the reason was already logged where the retrieval was attempted
                return null;
            }

            DocumentText documentText = retrieved.text;
            String documentId = documentText.getId().toString();
            if (excludedIds.contains(documentId)) {
                log.info("skipping processing for excluded id " + documentId);
                return null;
            }
            if (StringUtils.isBlank(documentText.getText())) {
                return null;
            }

            final eu.dnetlib.iis.ingest.pmc.metadata.schemas.ExtractedDocumentMetadata.Builder output =
                    eu.dnetlib.iis.ingest.pmc.metadata.schemas.ExtractedDocumentMetadata.newBuilder();
            output.setId(documentText.getId());
            String pmcXml = documentText.getText().toString();
            try {
                output.setText(MetadataImporter.extractText(pmcXml, oaiNamespace));
                MetadataImporter.extractMetadata(pmcXml, output);
                return new IngestRecord(output.build(), null);
            } catch (Exception e) {
                log.error("unexpected exception occured while ingesting PMC record " + documentId, e);
                // parity with MetadataImporter.handleException: empty meta record (so the document
                // is not retried) plus a fault carrying the source xml
                if (!output.hasText()) {
                    output.setText("");
                }
                if (!output.hasEntityType()) {
                    output.setEntityType(JatsXmlHandler.ENTITY_TYPE_UNKNOWN);
                }
                Map<CharSequence, CharSequence> supplementaryData = new HashMap<>();
                supplementaryData.put(FAULT_TEXT, documentText.getText());
                return new IngestRecord(output.build(),
                        FaultUtils.exceptionToFault(documentText.getId(), e, supplementaryData));
            }
        }
    }

    //------------------------ PARAMETERS --------------------------

    @Parameters(separators = "=")
    public static class Params implements Serializable {

        private static final long serialVersionUID = 1L;

        @Parameter(names = "-input", required = true)
        public String input;

        @Parameter(names = "-outputRoot")
        public String outputRoot;

        @Parameter(names = "-outputNameMeta")
        public String outputNameMeta = "meta";

        @Parameter(names = "-outputNameFault")
        public String outputNameFault = "fault";

        @Parameter(names = "-excludedIds")
        public String excludedIds = eu.dnetlib.iis.common.WorkflowRuntimeParameters.UNDEFINED_NONEMPTY_VALUE;

        @Parameter(names = "-reportPropertiesPrefix")
        public String reportPropertiesPrefix = DEFAULT_REPORT_PREFIX;

        @Parameter(names = "-outputReportRootPath")
        public String outputReportRootPath;

        @Parameter(names = "-outputReportRelativePath")
        public String outputReportRelativePath = "import_ingest_pmc";

        @Parameter(names = "-ingestMetadataOaiNamespace")
        public String ingestMetadataOaiNamespace = "http://www.openarchives.org/OAI/2.0/";

        private transient org.jdom.Namespace oaiNamespace;

        /** Set of identifiers excluded from processing, mirroring the MapReduce mapper. */
        public Set<String> excludedIds() {
            if (excludedIds == null || excludedIds.trim().isEmpty()
                    || eu.dnetlib.iis.common.WorkflowRuntimeParameters.UNDEFINED_NONEMPTY_VALUE
                            .equals(excludedIds)) {
                return Collections.emptySet();
            }
            return new HashSet<>(Arrays.asList(StringUtils.split(excludedIds.trim(), ',')));
        }

        public org.jdom.Namespace oaiNamespace() {
            if (oaiNamespace == null) {
                oaiNamespace = org.jdom.Namespace.getNamespace(ingestMetadataOaiNamespace);
            }
            return oaiNamespace;
        }
    }

    /**
     * PMC metadata (pre-transformation schema) and faults produced by a single {@link #ingest} call.
     */
    public static final class IngestResult implements Serializable {

        private static final long serialVersionUID = 1L;

        public final JavaRDD<eu.dnetlib.iis.ingest.pmc.metadata.schemas.ExtractedDocumentMetadata> meta;
        public final JavaRDD<Fault> fault;
        /** Exact counters of the text retrieval stage feeding this ingestion. */
        public final RetrievalCounters retrievalCounters;
        /** Exact number of records written to the meta output (including the empty markers). */
        public final long metaCount;
        /** Exact number of fault records. */
        public final long faultCount;

        IngestResult(JavaRDD<eu.dnetlib.iis.ingest.pmc.metadata.schemas.ExtractedDocumentMetadata> meta,
                JavaRDD<Fault> fault, long metaCount, long faultCount,
                RetrievalCounters retrievalCounters) {
            this.meta = meta;
            this.fault = fault;
            this.metaCount = metaCount;
            this.faultCount = faultCount;
            this.retrievalCounters = retrievalCounters;
        }
    }
}
