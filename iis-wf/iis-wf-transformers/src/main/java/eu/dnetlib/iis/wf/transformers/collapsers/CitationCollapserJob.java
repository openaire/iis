package eu.dnetlib.iis.wf.transformers.collapsers;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.lang3.StringUtils;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;

import eu.dnetlib.iis.common.citations.schemas.Citation;
import eu.dnetlib.iis.common.citations.schemas.CitationEntry;
import eu.dnetlib.iis.common.java.io.HdfsUtils;
import eu.dnetlib.iis.common.report.ReportEntryFactory;
import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.common.spark.JavaSparkContextFactory;
import pl.edu.icm.sparkutils.avro.SparkAvroLoader;
import pl.edu.icm.sparkutils.avro.SparkAvroSaver;
import scala.Tuple2;

/**
 * Deduplicates citations by source document and position, and writes the citation report.
 */
public class CitationCollapserJob {

    public static void main(String[] args) throws Exception {
        Params params = new Params();
        new JCommander(params).parse(args);

        try (JavaSparkContext sc = JavaSparkContextFactory.withConfAndKryo(new SparkConf())) {
            CollapserJobSupport.validatePaths(sc.hadoopConfiguration(), params.input, params.output, params.outputReport);
            HdfsUtils.remove(sc.hadoopConfiguration(), params.output);
            HdfsUtils.remove(sc.hadoopConfiguration(), params.outputReport);
            SparkAvroLoader loader = new SparkAvroLoader();
            SparkAvroSaver saver = new SparkAvroSaver();

            JavaRDD<Citation> input = loader.loadJavaRDD(sc, params.input, Citation.class);
            JavaRDD<Citation> collapsed = CollapserJobSupport.groupByField(input, "sourceDocumentId")
                    .values().flatMap(citations -> collapse(citations).iterator());
            saver.saveJavaRDD(collapsed, Citation.SCHEMA$, params.output);

            // Count the written output, not task-side accumulators, so retries and recomputation
            // cannot change the report or count a different representative.
            JavaRDD<Citation> written = loader.loadJavaRDD(sc, params.output, Citation.class);
            JavaPairRDD<String, long[]> documentCounts = written.mapToPair(citation ->
                    new Tuple2<>(citation.getSourceDocumentId().toString(), new long[] {
                            StringUtils.isNotBlank(citation.getEntry().getRawText()) ? 1 : 0,
                            StringUtils.isNotBlank(citation.getEntry().getDestinationDocumentId()) ? 1 : 0
                    })).reduceByKey((a, b) -> new long[] {a[0] + b[0], a[1] + b[1]});
            long[] totals = documentCounts.values().map(counts -> new long[] {
                    counts[0], counts[0] > 0 ? 1 : 0, counts[1], counts[1] > 0 ? 1 : 0
            }).fold(new long[4], (a, b) -> new long[] {
                    a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3]
            });
            List<ReportEntry> report = List.of(
                    ReportEntryFactory.createCounterReportEntry("processing.citationTextExtraction.citations", totals[0]),
                    ReportEntryFactory.createCounterReportEntry("processing.citationTextExtraction.docs", totals[1]),
                    ReportEntryFactory.createCounterReportEntry("processing.citationMatching.citDocReferences.deduped", totals[2]),
                    ReportEntryFactory.createCounterReportEntry("processing.citationMatching.docs.deduped", totals[3]));
            saver.saveJavaRDD(sc.parallelize(report, 1), ReportEntry.SCHEMA$, params.outputReport);
        }
    }

    static List<Citation> collapse(Iterable<Citation> citations) {
        Map<Integer, Citation> byPosition = new HashMap<>();
        for (Citation citation : citations) {
            Integer position = citation.getEntry().getPosition();
            Citation existing = byPosition.get(position);
            if (existing == null) {
                byPosition.put(position, citation);
            } else {
                merge(existing.getEntry(), citation.getEntry());
            }
        }
        return new ArrayList<>(byPosition.values());
    }

    private static void merge(CitationEntry existing, CitationEntry update) {
        if (update.getDestinationDocumentId() != null && update.getConfidenceLevel() != null
                && (existing.getDestinationDocumentId() == null || existing.getConfidenceLevel() == null
                    || existing.getConfidenceLevel() < update.getConfidenceLevel())) {
            existing.setDestinationDocumentId(update.getDestinationDocumentId());
            existing.setConfidenceLevel(update.getConfidenceLevel());
        }
        existing.getExternalDestinationDocumentIds().putAll(update.getExternalDestinationDocumentIds());
        if (update.getRawText() != null && !update.getRawText().isEmpty()) {
            existing.setRawText(update.getRawText());
        }
    }

    @Parameters(separators = "=")
    private static class Params {
        @Parameter(names = "-input", required = true)
        private String input;

        @Parameter(names = "-output", required = true)
        private String output;

        @Parameter(names = "-outputReport", required = true)
        private String outputReport;
    }
}
