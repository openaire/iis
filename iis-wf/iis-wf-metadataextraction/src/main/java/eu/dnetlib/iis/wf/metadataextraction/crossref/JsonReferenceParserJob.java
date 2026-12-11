package eu.dnetlib.iis.wf.metadataextraction.crossref;

import static eu.dnetlib.iis.common.spark.SparkSessionSupport.runWithSparkSession;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.log4j.Logger;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.PairFlatMapFunction;
import org.apache.spark.api.java.function.PairFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.storage.StorageLevel;

import scala.Tuple2;
import scala.Tuple3;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;

import eu.dnetlib.iis.audit.schemas.Fault;
import eu.dnetlib.iis.common.cache.CacheMetadataManagingProcess;
import eu.dnetlib.iis.common.cache.CacheStorageUtils;
import eu.dnetlib.iis.common.cache.CacheStorageUtils.CacheRecordType;
import eu.dnetlib.iis.common.cache.CacheStorageUtils.OutputPaths;
import eu.dnetlib.iis.common.fault.FaultUtils;
import eu.dnetlib.iis.common.java.io.HdfsUtils;
import eu.dnetlib.iis.common.lock.LockManager;
import eu.dnetlib.iis.common.lock.LockManagerUtils;
import eu.dnetlib.iis.common.report.ReportEntryFactory;
import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.metadataextraction.schemas.ExtractedDocumentMetadata;
import eu.dnetlib.iis.metadataextraction.schemas.Range;
import eu.dnetlib.iis.metadataextraction.schemas.ReferenceBasicMetadata;
import eu.dnetlib.iis.metadataextraction.schemas.ReferenceMetadata;
import eu.dnetlib.iis.wf.metadataextraction.parser.ParsedReference;
import eu.dnetlib.iis.wf.metadataextraction.parser.ParsedReferenceFiller;
import eu.dnetlib.iis.wf.metadataextraction.parser.ReferenceTextParser;
import eu.dnetlib.iis.wf.metadataextraction.parser.ReferenceTextParserFactory;
import eu.dnetlib.iis.wf.metadataextraction.parser.ReferenceTextUtils;
import pl.edu.icm.sparkutils.avro.SparkAvroLoader;
import pl.edu.icm.sparkutils.avro.SparkAvroSaver;

/**
 * Job responsible for parsing JSON-formatted bibliographic references and converting them
 * into {@link ExtractedDocumentMetadata} Avro records.
 * <p>
 * Input consists of gzip-compressed JSON packages, each containing one JSON record per line.
 * Records are grouped by the {@code id} field. Fields explicitly defined in the JSON record
 * are mapped directly to the target Avro model; the raw unstructured reference text is parsed
 * using CERMINE's {@link CRFBibReferenceParser} to populate fields not covered by the explicit mapping.
 * <p>
 * Because the reference parsing (especially with Grobid) is extremely resource consuming and
 * may take days for the full set of records, the results are cached: for a given document
 * ({@code id}) the parsing is executed only once, i.e. all the input records identified with an
 * already cached id are skipped, which makes it possible to run the job incrementally on a
 * subset of the input without losing the outcome of the previous runs.
 * <p>
 * Documents which failed with a fatal error are stored in the cache as {@link Fault} records so
 * they are not retried (and the job is not interrupted) by the subsequent runs.
 *
 * @author mhorst
 */
public class JsonReferenceParserJob {

    private static final Logger log = Logger.getLogger(JsonReferenceParserJob.class);

    private static SparkAvroSaver avroSaver = new SparkAvroSaver();

    private static SparkAvroLoader avroLoader = new SparkAvroLoader();

    private static final String DEFAULT_EXTRACTED_BY = "crossrefBibrefParser";

    private static final String DEFAULT_REFERENCE_PARSER = ReferenceTextParserFactory.PARSER_CERMINE;

    private static final int DEFAULT_GROBID_CONNECTION_TIMEOUT = 30000;

    private static final int DEFAULT_GROBID_READ_TIMEOUT = 60000;

    private static final int DEFAULT_GROBID_BATCH_SIZE = 25;

    /**
     * Mapping of the JSON record field names holding external identifiers to the
     * identifier types stored in references[]#basicMetadata#externalIds. DOI is kept
     * lowercase to match the convention used by the reference parsers
     * ({@link ParsedReference#addExternalId(String, String)}), so identifiers coming
     * from the JSON record and from the parsed text never collide under two keys.
     */
    private static final Map<String, String> EXTERNAL_ID_FIELDS = createExternalIdFields();

    private static Map<String, String> createExternalIdFields() {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("DOI", "doi");
        fields.put("ISSN", "ISSN");
        fields.put("ISBN", "ISBN");
        return Collections.unmodifiableMap(fields);
    }

    private static final String COUNTER_PROCESSED_DOCUMENTS = "processing.crossref.referenceParser.documents";

    private static final String COUNTER_PROCESSED_REFERENCES = "processing.crossref.referenceParser.references";

    private static final String COUNTER_FROMCACHE_TOTAL = "processing.crossref.referenceParser.fromCache.total";

    private static final String COUNTER_PROCESSED_TOTAL = "processing.crossref.referenceParser.processed.total";

    private static final String COUNTER_PROCESSED_FAULT = "processing.crossref.referenceParser.processed.fault";

    /**
     * Marker used while matching the input against the cache contents for a document which was
     * already parsed in one of the previous runs.
     */
    private static final byte CACHED_DOCUMENT_MARKER = 1;

    /**
     * Marker used while matching the input against the cache contents for a document which failed
     * with a fatal error in one of the previous runs.
     */
    private static final byte CACHED_FAULT_MARKER = 2;

    private static final byte INPUT_DOCUMENT_MARKER = 4;

    /**
     * Storage level used for the RDDs consumed by multiple actions of this job. Both the documents
     * and the faults may be as large as the whole dataset, so they are persisted on disk only:
     * keeping them in the executor heap starves the execution memory needed for shuffling, which
     * ends up with OutOfMemoryErrors.
     */
    private static final StorageLevel CACHE_STORAGE_LEVEL = StorageLevel.DISK_ONLY();

    // ----------------------------- MAIN -----------------------------

    public static void main(String[] args) throws Exception {
        JsonReferenceParserJobParameters params = new JsonReferenceParserJobParameters();
        JCommander jcommander = new JCommander(params);
        jcommander.parse(args);

        SparkConf conf = new SparkConf();
        runWithSparkSession(conf, params.isSparkSessionShared, spark -> {

            JavaSparkContext sc = new JavaSparkContext(spark.sparkContext());
            Configuration hadoopConf = sc.hadoopConfiguration();

            HdfsUtils.remove(hadoopConf, params.getOutputPath());
            HdfsUtils.remove(hadoopConf, params.getOutputFaultPath());
            HdfsUtils.remove(hadoopConf, params.getOutputReportPath());

            String extractedBy = params.extractedBy != null ? params.extractedBy : DEFAULT_EXTRACTED_BY;
            String referenceParserType = params.referenceParser != null
                    ? params.referenceParser : DEFAULT_REFERENCE_PARSER;
            int grobidConnectionTimeout = params.grobidConnectionTimeout != null
                    ? params.grobidConnectionTimeout : DEFAULT_GROBID_CONNECTION_TIMEOUT;
            int grobidReadTimeout = params.grobidReadTimeout != null
                    ? params.grobidReadTimeout : DEFAULT_GROBID_READ_TIMEOUT;
            int grobidBatchSize = params.grobidBatchSize != null
                    ? params.grobidBatchSize : DEFAULT_GROBID_BATCH_SIZE;

            LockManager lockManager = LockManagerUtils.instantiateLockManager(
                    params.getLockManagerFactoryClassName(), hadoopConf);

            final Path cacheRootDir = new Path(params.getCacheRootDir());
            CacheMetadataManagingProcess cacheManager = new CacheMetadataManagingProcess();
            String existingCacheId = cacheManager.getExistingCacheId(hadoopConf, cacheRootDir);

            // ----------------------------- INPUT -----------------------------

            Dataset<Row> jsonDf = spark.read().json(params.inputPath);

            // each input JSON record is identified by the 'id' field which is also the
            // ExtractedDocumentMetadata#id of the document the reference belongs to
            JavaPairRDD<String, Row> inputRowsByDocId = jsonDf.toJavaRDD().flatMapToPair(row -> {
                String documentId = extractDocumentId(row);
                if (documentId == null) {
                    log.warn("skipping input record without 'id' field");
                    return Collections.<Tuple2<String, Row>>emptyList().iterator();
                }
                return Collections.singletonList(new Tuple2<>(documentId, row)).iterator();
            });

            // ----------------------------- CURRENT CACHE CONTENTS -----------------------------

            // documents parsed by the previous runs and the documents which failed with a fatal
            // error: none of them is subject to the extremely resource consuming parsing again
            JavaRDD<ExtractedDocumentMetadata> cachedDocuments = CacheStorageUtils.getRddOrEmpty(sc, avroLoader,
                    cacheRootDir, existingCacheId, CacheRecordType.data, ExtractedDocumentMetadata.class);
            JavaRDD<Fault> cachedFaults = CacheStorageUtils.getRddOrEmpty(sc, avroLoader, cacheRootDir,
                    existingCacheId, CacheRecordType.fault, Fault.class);

            // ----------------------------- INPUT MATCHED WITH CACHE CONTENTS -----------------------------

            JavaRDD<Row> rowsToBeProcessed;
            JavaRDD<ExtractedDocumentMetadata> documentsReturnedFromCache;
            Tuple3<Long, Long, Long> cacheCounters;
            if (CacheMetadataManagingProcess.UNDEFINED.equals(existingCacheId)) {
                // A first run has no cache to match: parse directly from the input partitions.
                rowsToBeProcessed = inputRowsByDocId.values();
                documentsReturnedFromCache = cachedDocuments;
                cacheCounters = new Tuple3<>(0L, 0L, 0L);
            } else {
                JavaPairRDD<String, Byte> cacheMarkers = cachedDocuments
                        .mapToPair(x -> new Tuple2<>(asString(x.getId()), CACHED_DOCUMENT_MARKER))
                        .union(cachedFaults.mapToPair(
                                x -> new Tuple2<>(asString(x.getInputObjectId()), CACHED_FAULT_MARKER)));

                // Count one set of flags per identifier, without shuffling or grouping JSON rows.
                JavaPairRDD<String, Byte> inputAndCacheMarkers = inputRowsByDocId
                        .mapValues(row -> INPUT_DOCUMENT_MARKER)
                        .union(cacheMarkers)
                        .reduceByKey((a, b) -> (byte) (a | b));
                cacheCounters = inputAndCacheMarkers.values()
                        .map(JsonReferenceParserJob::countCacheEntries)
                        .fold(new Tuple3<>(0L, 0L, 0L),
                                (a, b) -> new Tuple3<>(a._1() + b._1(), a._2() + b._2(), a._3() + b._3()));

                // A left anti-join tests cache membership without collecting all references of a
                // document into an in-memory cogroup while the slow parser consumes its rows.
                if (Arrays.asList(jsonDf.columns()).contains("id")) {
                    Dataset<Row> validInput = spark.createDataFrame(inputRowsByDocId.values(), jsonDf.schema());
                    Dataset<Row> cacheIds = spark.createDataset(cacheMarkers.keys().rdd(), Encoders.STRING())
                            .toDF("cachedId");
                    rowsToBeProcessed = validInput.join(cacheIds,
                            validInput.col("id").cast("string").equalTo(cacheIds.col("cachedId")), "left_anti")
                            .javaRDD();
                } else {
                    rowsToBeProcessed = sc.emptyRDD();
                }

                if (cacheCounters._3() == 0) {
                    documentsReturnedFromCache = cachedDocuments;
                } else {
                    JavaRDD<String> documentIdsReturnedFromCache = inputAndCacheMarkers
                            .filter(x -> hasMarker(x._2(), INPUT_DOCUMENT_MARKER)
                                    && hasMarker(x._2(), CACHED_DOCUMENT_MARKER))
                            .keys();
                    documentsReturnedFromCache = cachedDocuments
                            .mapToPair(x -> new Tuple2<>(asString(x.getId()), x))
                            .join(documentIdsReturnedFromCache.mapToPair(
                                    id -> new Tuple2<>(id, CACHED_DOCUMENT_MARKER)))
                            .values()
                            .map(x -> x._1());
                }
            }

            // ----------------------------- PARSING -----------------------------

            // Partition-level parse: map each partition of (id, ref) JSON records into
            // (documentId, parsing result) tuples. The reference parsing (CERMINE or Grobid)
            // happens here, fully parallel, before the parsed references are grouped by document
            // id. For Grobid, citations are sent to the server in batches of grobidBatchSize per
            // HTTP request so the number of in-flight requests stays proportional to the number
            // of concurrently running tasks, i.e. matched to the Grobid engine capacity.
            JavaPairRDD<CharSequence, ReferenceParsingResult> parsedByDocIdRdd = rowsToBeProcessed
                    .mapPartitionsToPair(new RowPartitionToReferenceMapper(referenceParserType,
                            params.grobidServerUrl, grobidConnectionTimeout, grobidReadTimeout,
                            grobidBatchSize));

            // Group only the compact parsing results by document id and build either the document
            // or a fault from them
            JavaPairRDD<CharSequence, DocumentParsingResult> parsedDocumentsAndFaults = parsedByDocIdRdd
                    .groupByKey()
                    .mapToPair(new GroupedReferencesToResultMapper(extractedBy));
            // consumed for cache storage, output and counters: persisting makes the parsing executed
            // only once
            parsedDocumentsAndFaults.persist(CACHE_STORAGE_LEVEL);

            JavaRDD<ExtractedDocumentMetadata> parsedDocuments = parsedDocumentsAndFaults
                    .filter(x -> x._2.getDocument() != null)
                    .values().map(DocumentParsingResult::getDocument);
            JavaRDD<Fault> parsingFaults = parsedDocumentsAndFaults
                    .filter(x -> x._2.getFault() != null)
                    .values().map(DocumentParsingResult::getFault);

            // (documents parsed in this run, faults reported in this run) - the single action
            // materializing the parsing outcome
            Tuple2<Long, Long> parsedCounts = parsedDocumentsAndFaults
                    .map(x -> x._2.getDocument() != null ? new Tuple2<>(1L, 0L) : new Tuple2<>(0L, 1L))
                    .fold(new Tuple2<>(0L, 0L),
                            (a, b) -> new Tuple2<>(a._1() + b._1(), a._2() + b._2()));

            if (parsedCounts._1() + parsedCounts._2() > 0) {
                // storing new cache entry composed of the previously cached documents and the ones
                // processed in this run (both successful and faulted)
                CacheStorageUtils.storeInCache(avroSaver, ExtractedDocumentMetadata.SCHEMA$,
                        cachedDocuments.union(parsedDocuments), cachedFaults.union(parsingFaults), cacheRootDir,
                        lockManager, cacheManager, hadoopConf, params.numberOfEmittedFiles);
            }

            // ----------------------------- OUTPUT -----------------------------

            JavaRDD<ExtractedDocumentMetadata> documentsToBeWritten = documentsReturnedFromCache
                    .union(parsedDocuments);
            documentsToBeWritten.persist(CACHE_STORAGE_LEVEL);

            // (documents, references) written at the output
            Tuple2<Long, Long> outputCounts = documentsToBeWritten
                    .map(doc -> new Tuple2<>(1L,
                            (long) (doc.getReferences() != null ? doc.getReferences().size() : 0)))
                    .fold(new Tuple2<>(0L, 0L),
                            (a, b) -> new Tuple2<>(a._1() + b._1(), a._2() + b._2()));

            storeInOutput(
                    documentsToBeWritten,
                    // notice: we do not propagate faults from cache, only new faults are written
                    parsingFaults,
                    generateReportEntries(sc, outputCounts._1(), outputCounts._2(),
                            cacheCounters._1() + cacheCounters._2(),
                            parsedCounts._1() + parsedCounts._2(), parsedCounts._2()),
                    new OutputPaths(params), params.numberOfEmittedFiles);
        });
    }

    // ----------------------------- PRIVATE -----------------------------

    /**
     * Extracts the document identifier from an input JSON record.
     *
     * @return the value of the 'id' field or null when the record does not carry
     *         a usable identifier
     */
    private static String extractDocumentId(Row row) {
        String documentId = getString(row, "id");
        return StringUtils.isNotBlank(documentId) ? documentId : null;
    }

    /**
     * Counts the cache entries of a single document as a (cached documents, cached faults, cache
     * entries outside of the input) tuple. Only the documents present in the current input are
     * taken into account when counting the cache hits - cache entries pointing at documents which
     * are not a part of this run's input are counted separately.
     */
    private static Tuple3<Long, Long, Long> countCacheEntries(byte markers) {
        boolean presentInInput = hasMarker(markers, INPUT_DOCUMENT_MARKER);
        boolean cachedDocument = hasMarker(markers, CACHED_DOCUMENT_MARKER);
        boolean cachedFault = hasMarker(markers, CACHED_FAULT_MARKER);
        if (!presentInInput) {
            // the document exists in the cache but not in the current input
            return new Tuple3<>(0L, 0L, cachedDocument || cachedFault ? 1L : 0L);
        }
        if (cachedDocument) {
            return new Tuple3<>(1L, 0L, 0L);
        }
        return new Tuple3<>(0L, cachedFault ? 1L : 0L, 0L);
    }

    private static boolean hasMarker(byte markers, byte marker) {
        return (markers & marker) != 0;
    }

    private static String asString(CharSequence value) {
        return value != null ? value.toString() : null;
    }

    /**
     * Safely extracts a string value from a Row, returning null if the field
     * is missing or contains a SQL null.
     */
    private static String getString(Row row, String fieldName) {
        try {
            int idx = row.fieldIndex(fieldName);
            if (row.isNullAt(idx)) {
                return null;
            }
            Object val = row.get(idx);
            return val != null ? val.toString() : null;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * Writes the job outcome: parsed documents, faults reported by this run and the report entries.
     */
    private static void storeInOutput(JavaRDD<ExtractedDocumentMetadata> documents, JavaRDD<Fault> faults,
            JavaRDD<ReportEntry> reports, OutputPaths outputPaths, int numberOfEmittedFiles) {
        avroSaver.saveJavaRDD(documents.repartition(numberOfEmittedFiles), ExtractedDocumentMetadata.SCHEMA$,
                outputPaths.getResult());
        avroSaver.saveJavaRDD(faults.repartition(numberOfEmittedFiles), Fault.SCHEMA$, outputPaths.getFault());
        avroSaver.saveJavaRDD(reports.repartition(1), ReportEntry.SCHEMA$, outputPaths.getReport());
    }

    private static JavaRDD<ReportEntry> generateReportEntries(JavaSparkContext sparkContext,
            long documentsCount, long referencesCount, long fromCacheCount, long processedCount,
            long processedFaultsCount) {
        List<ReportEntry> reportEntries = new ArrayList<>();
        reportEntries.add(ReportEntryFactory.createCounterReportEntry(COUNTER_PROCESSED_DOCUMENTS, documentsCount));
        reportEntries.add(ReportEntryFactory.createCounterReportEntry(COUNTER_PROCESSED_REFERENCES, referencesCount));
        reportEntries.add(ReportEntryFactory.createCounterReportEntry(COUNTER_FROMCACHE_TOTAL, fromCacheCount));
        reportEntries.add(ReportEntryFactory.createCounterReportEntry(COUNTER_PROCESSED_TOTAL, processedCount));
        reportEntries.add(ReportEntryFactory.createCounterReportEntry(COUNTER_PROCESSED_FAULT, processedFaultsCount));
        return sparkContext.parallelize(reportEntries);
    }

    // ----------------------------- INNER CLASSES -----------------------------

    /**
     * Spark function that maps an input partition of JSON rows (id + ref struct)
     * into (documentId, parsing result) tuples.
     * <p>
     * The reference parsing (CERMINE or Grobid) is performed here - before any
     * shuffle - on the input partitions, fully parallel and decoupled from group
     * sizes and key skew. For the Grobid parser, citations are accumulated and
     * sent to the server in batches of {@link #batchSize} per HTTP request
     * (/api/processCitationList), keeping the number of in-flight requests
     * proportional to the number of concurrently running tasks rather than to
     * the number of rows, i.e. matched to the Grobid engine capacity.
     * <p>
     * Any fatal failure is turned into a {@link ReferenceParsingResult} carrying a
     * {@link Fault} instead of interrupting this long lasting job.
     */
    private static class RowPartitionToReferenceMapper
            implements PairFlatMapFunction<Iterator<Row>, CharSequence, ReferenceParsingResult> {

        private static final long serialVersionUID = 1L;

        private static final int DEFAULT_BATCH_SIZE = 25;

        /**
         * Upper bound on the cumulative citation length (in characters) sent in a
         * single /api/processCitationList request. Keeps batches within the Grobid
         * citation model batch/sequence limits so oversized batches are not rejected
         * (which would otherwise force an expensive per-citation fallback).
         */
        private static final int DEFAULT_MAX_BATCH_CHARS = 8000;

        private final String referenceParserType;

        private final String grobidServerUrl;

        private final int grobidConnectionTimeout;

        private final int grobidReadTimeout;

        private final int batchSize;

        private transient ReferenceTextParser referenceParser;

        RowPartitionToReferenceMapper(String referenceParserType, String grobidServerUrl,
                int grobidConnectionTimeout, int grobidReadTimeout, int batchSize) {
            this.referenceParserType = referenceParserType;
            this.grobidServerUrl = grobidServerUrl;
            this.grobidConnectionTimeout = grobidConnectionTimeout;
            this.grobidReadTimeout = grobidReadTimeout;
            this.batchSize = batchSize > 0 ? batchSize : DEFAULT_BATCH_SIZE;
        }

        @Override
        public Iterator<Tuple2<CharSequence, ReferenceParsingResult>> call(Iterator<Row> rows) throws Exception {
            return new LazyResultIterator(rows);
        }

        /**
         * Lazily converts the input rows into (documentId, parsing result) tuples, keeping
         * no more than a single reference batch in memory at a time.
         * <p>
         * The output of the whole partition must not be buffered: gzip input packages are
         * not splittable, so a single package corresponds to a partition and may hold a very
         * large number of references, which would otherwise exhaust the executor heap.
         */
        private class LazyResultIterator implements Iterator<Tuple2<CharSequence, ReferenceParsingResult>> {

            private final Iterator<Row> rows;

            /** Tuples produced by the most recently processed batch, awaiting consumption. */
            private final Deque<Tuple2<CharSequence, ReferenceParsingResult>> ready = new ArrayDeque<>();

            /** References awaiting parsing - never more than a single batch. */
            private final List<PendingReference> pending = new ArrayList<>(batchSize);

            private int pendingChars;

            /** Set when the partition level processing broke down for all the remaining rows. */
            private Throwable catastrophicFailure;

            LazyResultIterator(Iterator<Row> rows) {
                this.rows = rows;
            }

            @Override
            public boolean hasNext() {
                fill();
                return !ready.isEmpty();
            }

            @Override
            public Tuple2<CharSequence, ReferenceParsingResult> next() {
                fill();
                if (ready.isEmpty()) {
                    throw new NoSuchElementException();
                }
                return ready.poll();
            }

            /**
             * Processes input rows until at least one tuple is ready, so that both parsing and
             * fault reporting stay lazy.
             */
            private void fill() {
                if (catastrophicFailure != null) {
                    reportFailureForNextDocument();
                    return;
                }
                while (ready.isEmpty() && rows.hasNext()) {
                    try {
                        processNextRow();
                    } catch (Exception t) {
                        switchToCatastrophicFailure(t);
                    }
                }
                if (ready.isEmpty() && !pending.isEmpty()) {
                    // flush the last, incomplete batch of this partition
                    try {
                        flushPendingBatch(pending, ready);
                    } catch (Exception t) {
                        switchToCatastrophicFailure(t);
                    }
                }
            }

            /**
             * Switches to catastrophic failure mode: every document which could not be
             * processed is reported as a fault instead of interrupting this long lasting job.
             */
            private void switchToCatastrophicFailure(Throwable t) {
                log.error("fatal failure while parsing references, reporting faults for "
                        + "the documents which could not be processed", t);
                catastrophicFailure = t;
                for (PendingReference pendingRef : pending) {
                    ready.add(new Tuple2<CharSequence, ReferenceParsingResult>(pendingRef.id,
                            ReferenceParsingResult.failure(pendingRef.id, t)));
                }
                pending.clear();
                pendingChars = 0;
            }

            /**
             * Reports a fault for the next not yet processed document while in catastrophic
             * failure mode - lazily as well, so a huge partition is not materialized either.
             */
            private void reportFailureForNextDocument() {
                while (ready.isEmpty() && rows.hasNext()) {
                    String id = extractDocumentId(rows.next());
                    if (id != null) {
                        ready.add(new Tuple2<CharSequence, ReferenceParsingResult>(id,
                                ReferenceParsingResult.failure(id, catastrophicFailure)));
                    }
                }
            }

            /**
             * Processes a single input row, either emitting its tuple right away (references
             * carrying nothing to parse) or queueing it for the next parser batch.
             */
            private void processNextRow() throws Exception {
                Row row = rows.next();
                String id = extractDocumentId(row);
                if (id == null) {
                    log.warn("skipping input record without 'id' field");
                    return;
                }
                try {
                    if (row.isNullAt(row.fieldIndex("ref"))) {
                        return;
                    }
                    Row refRow = row.getStruct(row.fieldIndex("ref"));
                    String unstructured = getString(refRow, "unstructured");
                    if (ReferenceTextUtils.isOmitted(unstructured)) {
                        // nothing to parse (blank or too short to carry any bibliographic
                        // data) - map only the explicitly defined JSON fields
                        ReferenceBasicMetadata basicMetadata = mapExplicitFields(refRow).build();
                        ready.add(new Tuple2<CharSequence, ReferenceParsingResult>(id,
                                ReferenceParsingResult.success(buildReferenceMetadata(refRow, basicMetadata))));
                    } else {
                        pending.add(new PendingReference(id, refRow, unstructured));
                        pendingChars += unstructured.length();
                        if (pending.size() >= batchSize || pendingChars >= DEFAULT_MAX_BATCH_CHARS) {
                            flushPendingBatch(pending, ready);
                            pendingChars = 0;
                        }
                    }
                } catch (Exception t) {
                    // a single malformed record must not interrupt this long lasting job:
                    // the fatal failure is reported as a Fault for the affected document
                    // so it is not retried by the subsequent (incremental) runs either
                    log.error("fatal failure while processing the input record of document " + id, t);
                    ready.add(new Tuple2<CharSequence, ReferenceParsingResult>(id,
                            ReferenceParsingResult.failure(id, t)));
                }
            }
        }

        /**
         * Parses the raw text of all pending references (as a single parser batch)
         * and fills the ready queue with the resulting (id, parsing result) tuples.
         */
        private void flushPendingBatch(List<PendingReference> pending,
                Deque<Tuple2<CharSequence, ReferenceParsingResult>> ready) throws Exception {
            if (pending.isEmpty()) {
                return;
            }
            try {
                List<String> texts = new ArrayList<>(pending.size());
                for (PendingReference pendingRef : pending) {
                    texts.add(pendingRef.unstructured);
                }
                List<ParsedReference> parsedList = getReferenceParser().parse(texts);
                for (int i = 0; i < pending.size(); i++) {
                    PendingReference pendingRef = pending.get(i);
                    ParsedReference parsed = parsedList != null && i < parsedList.size() ? parsedList.get(i) : null;
                    ReferenceBasicMetadata.Builder basicBuilder = mapExplicitFields(pendingRef.refRow);
                    if (parsed != null) {
                        ParsedReferenceFiller.applyParsedFields(basicBuilder, parsed);
                    }
                    ready.add(new Tuple2<CharSequence, ReferenceParsingResult>(pendingRef.id,
                            ReferenceParsingResult.success(
                                    buildReferenceMetadata(pendingRef.refRow, basicBuilder.build()))));
                }
            } catch (Exception e) {
                // batch-level failure (e.g. one malformed citation) - fall back to
                // per-citation parsing so a single bad reference does not sink the batch
                int totalChars = 0;
                for (PendingReference pendingRef : pending) {
                    totalChars += pendingRef.unstructured.length();
                }
                log.warn("Batch reference parsing failed (" + pending.size() + " citations, " + totalChars
                        + " chars); falling back to per-citation parsing. First citation: "
                        + StringUtils.abbreviate(pending.get(0).unstructured, 200), e);
                for (PendingReference pendingRef : pending) {
                    ReferenceBasicMetadata.Builder basicBuilder = mapExplicitFields(pendingRef.refRow);
                    try {
                        ParsedReference parsed = getReferenceParser().parse(pendingRef.unstructured);
                        if (parsed != null) {
                            ParsedReferenceFiller.applyParsedFields(basicBuilder, parsed);
                        }
                    } catch (Exception ex) {
                        log.warn("Unable to parse unstructured reference text: " +
                                StringUtils.abbreviate(pendingRef.unstructured, 200), ex);
                    }
                    ready.add(new Tuple2<CharSequence, ReferenceParsingResult>(pendingRef.id,
                            ReferenceParsingResult.success(
                                    buildReferenceMetadata(pendingRef.refRow, basicBuilder.build()))));
                }
            } finally {
                pending.clear();
            }
        }

        /**
         * Returns the reference text parser, initializing it lazily on first use
         * (handles deserialization where the transient field is null).
         */
        private ReferenceTextParser getReferenceParser() {
            if (referenceParser == null) {
                referenceParser = ReferenceTextParserFactory.create(referenceParserType,
                        grobidServerUrl, grobidConnectionTimeout, grobidReadTimeout);
            }
            return referenceParser;
        }

        /**
         * Maps the explicitly defined JSON fields of a ref struct row into a
         * {@link ReferenceBasicMetadata} builder. Fields not covered here are
         * filled in later from the parsed unstructured text.
         */
        private static ReferenceBasicMetadata.Builder mapExplicitFields(Row refRow) {
            ReferenceBasicMetadata.Builder basicBuilder = ReferenceBasicMetadata.newBuilder();

            // --- Extract fields from JSON ref struct (only if non-blank) ---
            String articleTitle = getString(refRow, "article-title");
            String edition = getString(refRow, "edition");
            String firstPage = getString(refRow, "first-page");
            String issue = getString(refRow, "issue");
            String journalTitle = getString(refRow, "journal-title");
            String volume = getString(refRow, "volume");
            String year = getString(refRow, "year");
            String seriesTitle = getString(refRow, "series-title");
            String type = getString(refRow, "type");
            String isbn = getString(refRow, "ISBN");

            // --- Map directly from JSON fields ---

            // ref#article-title -> references[]#basicMetadata#title
            if (StringUtils.isNotBlank(articleTitle)) {
                basicBuilder.setTitle(articleTitle);
            }

            // ref#edition -> references[]#basicMetadata#edition
            if (StringUtils.isNotBlank(edition)) {
                basicBuilder.setEdition(edition);
            }

            // ref#first-page -> references[]#basicMetadata#pages#start
            if (StringUtils.isNotBlank(firstPage)) {
                basicBuilder.setPages(Range.newBuilder().setStart(firstPage).build());
            }

            // ref#issue -> references[]#basicMetadata#issue
            if (StringUtils.isNotBlank(issue)) {
                basicBuilder.setIssue(issue);
            }

            // ref#journal-title -> references[]#basicMetadata#journal
            if (StringUtils.isNotBlank(journalTitle)) {
                basicBuilder.setJournal(journalTitle);
            }

            // ref#volume -> references[]#basicMetadata#volume
            if (StringUtils.isNotBlank(volume)) {
                basicBuilder.setVolume(volume);
            }

            // ref#year -> references[]#basicMetadata#year
            if (StringUtils.isNotBlank(year)) {
                basicBuilder.setYear(year);
            }

            // ref#series-title -> references[]#basicMetadata#series
            if (StringUtils.isNotBlank(seriesTitle)) {
                basicBuilder.setSeries(seriesTitle);
            }

            // ref#type -> references[]#basicMetadata#type
            // If ref#type was not explicitly defined and ref#ISBN was set to a non blank value
            // we should set references[]#basicMetadata#type to a 'book' value.
            if (StringUtils.isNotBlank(type)) {
                basicBuilder.setType(type);
            } else if (StringUtils.isNotBlank(isbn)) {
                basicBuilder.setType("book");
            }

            // external identifiers (references[]#basicMetadata#externalIds) - driven by
            // the field-to-identifier-type mapping, so further identifier fields can be
            // supported by adding a single entry there
            Map<CharSequence, CharSequence> externalIds = new HashMap<>();
            for (Map.Entry<String, String> externalIdField : EXTERNAL_ID_FIELDS.entrySet()) {
                String idValue = getString(refRow, externalIdField.getKey());
                if (StringUtils.isNotBlank(idValue)) {
                    externalIds.put(externalIdField.getValue(), idValue);
                }
            }
            if (!externalIds.isEmpty()) {
                basicBuilder.setExternalIds(externalIds);
            }

            return basicBuilder;
        }

        /**
         * Builds a {@link ReferenceMetadata} from a ref struct row and its
         * already-populated {@link ReferenceBasicMetadata}.
         */
        private static ReferenceMetadata buildReferenceMetadata(Row refRow, ReferenceBasicMetadata basicMetadata) {
            ReferenceMetadata.Builder refBuilder = ReferenceMetadata.newBuilder();

            // --- Build ReferenceMetadata ---
            refBuilder.setBasicMetadata(basicMetadata);

            // ref#unstructured -> references[]#text
            // Omitted texts (blank or too short to carry any bibliographic data) are
            // not worth keeping - nothing could ever be extracted from them.
            String unstructured = getString(refRow, "unstructured");
            if (!ReferenceTextUtils.isOmitted(unstructured)) {
                refBuilder.setText(unstructured);
            }

            // position is explicitly left unset (unknown ordering)
            return refBuilder.build();
        }
    }

    /**
     * Reference awaiting parsing - keeps the id, the raw ref row and the
     * unstructured text together so a parsed result can be mapped back by index.
     */
    private static class PendingReference {

        private final String id;

        private final Row refRow;

        private final String unstructured;

        PendingReference(String id, Row refRow, String unstructured) {
            this.id = id;
            this.refRow = refRow;
            this.unstructured = unstructured;
        }
    }

    // ----------------------------- INNER TYPES -----------------------------

    /**
     * Outcome of processing a single input JSON record: either a parsed reference or a
     * fatal failure which prevented parsing it.
     * <p>
     * Failures are carried through the shuffle (so they can be aggregated per document)
     * instead of interrupting the job.
     */
    private static class ReferenceParsingResult implements Serializable {

        private static final long serialVersionUID = 1L;

        /** null when the reference could not be parsed */
        private final ReferenceMetadata referenceMetadata;

        /** null when the reference was parsed successfully */
        private final Fault fault;

        private ReferenceParsingResult(ReferenceMetadata referenceMetadata, Fault fault) {
            this.referenceMetadata = referenceMetadata;
            this.fault = fault;
        }

        static ReferenceParsingResult success(ReferenceMetadata referenceMetadata) {
            return new ReferenceParsingResult(referenceMetadata, null);
        }

        static ReferenceParsingResult failure(String documentId, Throwable throwable) {
            return new ReferenceParsingResult(null, FaultUtils.exceptionToFault(documentId, throwable, null));
        }

        ReferenceMetadata getReferenceMetadata() {
            return referenceMetadata;
        }

        Fault getFault() {
            return fault;
        }
    }

    /**
     * Outcome of processing a whole document (all the input records identified with the
     * same {@link ExtractedDocumentMetadata#getId()}): either the parsed document or a
     * fatal failure which prevented producing it.
     */
    private static class DocumentParsingResult implements Serializable {

        private static final long serialVersionUID = 1L;

        /** null when the document could not be produced */
        private final ExtractedDocumentMetadata document;

        /** null when the document was produced successfully */
        private final Fault fault;

        private DocumentParsingResult(ExtractedDocumentMetadata document, Fault fault) {
            this.document = document;
            this.fault = fault;
        }

        static DocumentParsingResult success(ExtractedDocumentMetadata document) {
            return new DocumentParsingResult(document, null);
        }

        static DocumentParsingResult failure(Fault fault) {
            return new DocumentParsingResult(null, fault);
        }

        ExtractedDocumentMetadata getDocument() {
            return document;
        }

        Fault getFault() {
            return fault;
        }
    }

    /**
     * Spark function that maps a grouped (documentId, [parsing results...]) tuple to
     * either an {@link ExtractedDocumentMetadata} Avro record or a {@link Fault}.
     * <p>
     * A document is considered processed successfully as soon as at least one of its
     * references was parsed - the references which failed with a fatal error are then
     * simply skipped (the explicit JSON fields are still mapped for the recoverable
     * failures already handled by {@link RowPartitionToReferenceMapper}).
     * <p>
     * A document whose references all failed with a fatal error is reported as a fault
     * so the job is not interrupted and the document is not retried by the subsequent
     * (incremental) runs.
     */
    private static class GroupedReferencesToResultMapper
            implements PairFunction<Tuple2<CharSequence, Iterable<ReferenceParsingResult>>, CharSequence, DocumentParsingResult> {

        private static final long serialVersionUID = 1L;

        private final String extractedBy;

        GroupedReferencesToResultMapper(String extractedBy) {
            this.extractedBy = extractedBy;
        }

        @Override
        public Tuple2<CharSequence, DocumentParsingResult> call(
                Tuple2<CharSequence, Iterable<ReferenceParsingResult>> t) throws Exception {
            CharSequence id = t._1();
            try {
                List<ReferenceMetadata> referenceMetadatas = new ArrayList<>();
                Fault firstFault = null;
                if (t._2() != null) {
                    for (ReferenceParsingResult outcome : t._2()) {
                        if (outcome.getReferenceMetadata() != null) {
                            referenceMetadatas.add(outcome.getReferenceMetadata());
                        } else if (firstFault == null) {
                            firstFault = outcome.getFault();
                        }
                    }
                }

                if (referenceMetadatas.isEmpty()) {
                    // nothing was parsed successfully for this document: the fatal failure is
                    // recorded as a fault (a group always carries at least one outcome)
                    return new Tuple2<CharSequence, DocumentParsingResult>(id,
                            DocumentParsingResult.failure(firstFault));
                }

                for (int i = 0; i < referenceMetadatas.size(); i++) {
                    referenceMetadatas.set(i, ReferenceMetadata.newBuilder(referenceMetadatas.get(i))
                            .setPosition(i + 1)
                            .build());
                }

                ExtractedDocumentMetadata.Builder builder = ExtractedDocumentMetadata.newBuilder();
                builder.setId(id);
                builder.setExtractedBy(extractedBy);
                builder.setText("");
                builder.setReferences(referenceMetadatas);

                return new Tuple2<CharSequence, DocumentParsingResult>(id,
                        DocumentParsingResult.success(builder.build()));
            } catch (Exception e) {
                // fatal failure while building the document: reported as a fault rather than
                // interrupting the job
                log.error("fatal failure while building ExtractedDocumentMetadata of document " + id, e);
                return new Tuple2<CharSequence, DocumentParsingResult>(id,
                        DocumentParsingResult.failure(FaultUtils.exceptionToFault(id, e, null)));
            }
        }
    }

    // ----------------------------- PARAMETERS -----------------------------

    @Parameters(separators = "=")
    private static class JsonReferenceParserJobParameters extends CacheStorageUtils.CachedStorageJobParameters {

        @Parameter(names = "-sharedSparkSession")
        private Boolean isSparkSessionShared = Boolean.FALSE;

        @Parameter(names = "-inputPath", required = true,
                description = "path to the input JSON datastore (gzip compressed packages, one JSON record per line)")
        private String inputPath;

        @Parameter(names = "-numberOfEmittedFiles", required = true,
                description = "number of files created at output and in cache")
        private int numberOfEmittedFiles;

        @Parameter(names = "-extractedBy", required = false,
                description = "value to set in ExtractedDocumentMetadata#extractedBy field")
        private String extractedBy;

        @Parameter(names = "-referenceParser", required = false,
                description = "reference text parser to use: 'cermine' (default) or 'grobid'")
        private String referenceParser;

        @Parameter(names = "-grobidServerUrl", required = false,
                description = "Grobid server location, required when -referenceParser is set to 'grobid'")
        private String grobidServerUrl;

        @Parameter(names = "-grobidConnectionTimeout", required = false,
                description = "Grobid connection timeout in ms")
        private Integer grobidConnectionTimeout;

        @Parameter(names = "-grobidReadTimeout", required = false,
                description = "Grobid read timeout in ms")
        private Integer grobidReadTimeout;

        @Parameter(names = "-grobidBatchSize", required = false,
                description = "number of citations sent to Grobid per /api/processCitationList request (default 32)")
        private Integer grobidBatchSize;
    }
}
