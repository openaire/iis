package eu.dnetlib.iis.wf.importer.content;

import java.io.Serializable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.util.TaskCompletionListener;

import com.beust.jcommander.Parameter;
import com.google.common.collect.Lists;

import eu.dnetlib.iis.common.report.ReportEntryFactory;
import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.wf.importer.ImportWorkflowRuntimeParameters;

/**
 * Shared Spark configuration, task lifecycle and reporting for content retrieval.
 */
public final class ContentRetrievalSparkSupport {

    private ContentRetrievalSparkSupport() {
    }

    /**
     * Retrieval settings passed from the Spark driver to each task.
     */
    public static class Params implements Serializable {

        private static final long serialVersionUID = 1L;

        @Parameter(names = "-maxFileSizeMb")
        public String maxFileSizeMb = "$UNDEFINED$";

        @Parameter(names = "-contentConnectionTimeout")
        public int contentConnectionTimeout = 60000;

        @Parameter(names = "-contentReadTimeout")
        public int contentReadTimeout = 60000;

        @Parameter(names = "-objectstoreS3Endpoint")
        public String objectstoreS3Endpoint = "$UNDEFINED$";

        /** Driver Hadoop configuration carried over to the task-side configuration. */
        public Map<String, String> hadoopConf;

        @Parameter(names = "-objectstoreS3KeystoreLocation")
        public String objectstoreS3KeystoreLocation = "$UNDEFINED$";
    }

    static void prepareHadoopConfiguration(JavaSparkContext sc, Params params) {
        if (params.hadoopConf == null) {
            // Task-side Configuration is built from scratch, so carry over driver settings such as
            // fs.defaultFS and HDFS HA properties needed by jceks://hdfs credential providers.
            params.hadoopConf = toMap(sc.hadoopConfiguration());
        }
    }

    /**
     * Builds a context inside a Spark task using the serializable driver parameters.
     */
    static ContentRetrievalContext createRetrievalContext(Params params) {
        Configuration conf = new Configuration();
        if (params.hadoopConf != null) {
            params.hadoopConf.forEach(conf::set);
        }
        conf.setInt(ImportWorkflowRuntimeParameters.IMPORT_CONTENT_CONNECTION_TIMEOUT,
                params.contentConnectionTimeout);
        conf.setInt(ImportWorkflowRuntimeParameters.IMPORT_CONTENT_READ_TIMEOUT,
                params.contentReadTimeout);
        if (isDefined(params.maxFileSizeMb)) {
            conf.set(ImportWorkflowRuntimeParameters.IMPORT_CONTENT_MAX_FILE_SIZE_MB, params.maxFileSizeMb);
        }
        if (isDefined(params.objectstoreS3Endpoint)) {
            conf.set(ImportWorkflowRuntimeParameters.IMPORT_CONTENT_OBJECT_STORE_S3_ENDPOINT,
                    params.objectstoreS3Endpoint);
        }
        if (isDefined(params.objectstoreS3KeystoreLocation)) {
            conf.set("hadoop.security.credential.provider.path", params.objectstoreS3KeystoreLocation);
        }
        ContentRetrievalContext retrievalContext = new ContentRetrievalContext(conf);
        registerCleanupOnTaskCompletion(retrievalContext);
        return retrievalContext;
    }

    /**
     * Releases each partition's context when its Spark task finishes, including failure or cancellation.
     */
    private static void registerCleanupOnTaskCompletion(ContentRetrievalContext retrievalContext) {
        TaskContext taskContext = TaskContext.get();
        if (taskContext == null) {
            return;
        }
        taskContext.addTaskCompletionListener(new TaskCompletionListener() {
            @Override
            public void onTaskCompletion(TaskContext context) {
                retrievalContext.close();
            }
        });
    }

    static List<ReportEntry> reportEntries(RetrievalCounters counters, String prefix) {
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

    private static boolean isDefined(String value) {
        return value != null && !"$UNDEFINED$".equals(value);
    }

    private static Map<String, String> toMap(Configuration conf) {
        Map<String, String> result = new HashMap<>();
        for (Map.Entry<String, String> entry : conf) {
            if (entry.getKey() != null && entry.getValue() != null) {
                result.put(entry.getKey(), entry.getValue());
            }
        }
        return result;
    }
}
