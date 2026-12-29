package eu.dnetlib.iis.wf.ingest;

import java.io.IOException;
import java.util.Objects;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.Function;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;

import eu.dnetlib.iis.common.spark.JavaSparkContextFactory;
import eu.dnetlib.iis.metadataextraction.schemas.DocumentText;
import pl.edu.icm.sparkutils.avro.SparkAvroLoader;
import pl.edu.icm.sparkutils.avro.SparkAvroSaver;

public final class DocumentTextIngestJob {

    private DocumentTextIngestJob() {
    }

    public static void run(String[] args, Function<DocumentText, DocumentText> extract) throws IOException {
        Params params = new Params();
        new JCommander(params).parse(args);

        try (JavaSparkContext sc = JavaSparkContextFactory.withConfAndKryo(new SparkConf())) {
            Path outputPath = new Path(params.output);
            FileSystem fs = outputPath.getFileSystem(sc.hadoopConfiguration());
            if (fs.exists(outputPath) && !fs.delete(outputPath, true)) {
                throw new IOException("Unable to delete output: " + outputPath);
            }

            JavaRDD<DocumentText> input = new SparkAvroLoader().loadJavaRDD(sc, params.input, DocumentText.class);
            JavaRDD<DocumentText> output = input.map(extract).filter(Objects::nonNull);
            new SparkAvroSaver().saveJavaRDD(output, DocumentText.SCHEMA$, params.output);
        }
    }

    @Parameters(separators = "=")
    private static class Params {
        @Parameter(names = "-input", required = true)
        private String input;

        @Parameter(names = "-output", required = true)
        private String output;
    }
}
