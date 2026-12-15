package eu.dnetlib.iis.wf.transformers.collapsers;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.avro.specific.SpecificRecordBase;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;

import eu.dnetlib.iis.common.java.io.HdfsUtils;
import eu.dnetlib.iis.common.spark.JavaSparkContextFactory;
import pl.edu.icm.sparkutils.avro.SparkAvroLoader;
import pl.edu.icm.sparkutils.avro.SparkAvroSaver;

/**
 * Groups Avro records by a possibly nested string field and collapses each group.
 */
public class BasicCollapserJob {

    public static void main(String[] args) throws Exception {
        Params params = new Params();
        new JCommander(params).parse(args);

        Class<? extends SpecificRecordBase> schemaClass =
                Class.forName(params.schemaClass).asSubclass(SpecificRecordBase.class);
        Class<? extends RecordCollapser> collapserClass =
                Class.forName(params.recordCollapser).asSubclass(RecordCollapser.class);
        collapserClass.getConstructor();
        List<String> significantFields = "$ALL$".equals(params.significantFields)
                ? null : Arrays.asList(params.significantFields.split(","));

        try (JavaSparkContext sc = JavaSparkContextFactory.withConfAndKryo(new SparkConf())) {
            CollapserJobSupport.validatePaths(sc.hadoopConfiguration(), params.input, params.output);
            HdfsUtils.remove(sc.hadoopConfiguration(), params.output);
            run(sc, params, schemaClass, collapserClass, significantFields);
        }
    }

    private static <T extends SpecificRecordBase> void run(JavaSparkContext sc, Params params, Class<T> schemaClass,
            Class<? extends RecordCollapser> collapserClass, List<String> significantFields) throws Exception {
        JavaRDD<T> input = new SparkAvroLoader().loadJavaRDD(sc, params.input, schemaClass);
        JavaRDD<SpecificRecordBase> output = CollapserJobSupport.groupByField(input, params.blockingField)
                .values()
                .mapPartitions(groups -> {
                    RecordCollapser collapser = collapserClass.getConstructor().newInstance();
                    List<SpecificRecordBase> records = new ArrayList<>();
                    return new java.util.Iterator<SpecificRecordBase>() {
                        private java.util.Iterator<? extends SpecificRecordBase> results =
                                java.util.Collections.emptyIterator();

                        @Override
                        public boolean hasNext() {
                            while (!results.hasNext() && groups.hasNext()) {
                                records.clear();
                                groups.next().forEach(records::add);
                                results = collapser.collapse(records, significantFields).iterator();
                            }
                            return results.hasNext();
                        }

                        @Override
                        public SpecificRecordBase next() {
                            if (!hasNext()) {
                                throw new java.util.NoSuchElementException();
                            }
                            return results.next();
                        }
                    };
                });
        new SparkAvroSaver().saveJavaRDD(output, schemaClass.getConstructor().newInstance().getSchema(), params.output);
    }

    @Parameters(separators = "=")
    private static class Params {
        @Parameter(names = "-input", required = true)
        private String input;

        @Parameter(names = "-output", required = true)
        private String output;

        @Parameter(names = "-schemaClass", required = true)
        private String schemaClass;

        @Parameter(names = "-blockingField", required = true)
        private String blockingField;

        @Parameter(names = "-recordCollapser")
        private String recordCollapser = BestFilledCollapser.class.getName();

        @Parameter(names = "-significantFields")
        private String significantFields = "$ALL$";
    }
}
