package eu.dnetlib.iis.wf.importer.content;

import static eu.dnetlib.iis.wf.importer.ImportWorkflowRuntimeParameters.IMPORT_CONTENT_CONNECTION_TIMEOUT;
import static eu.dnetlib.iis.wf.importer.ImportWorkflowRuntimeParameters.IMPORT_CONTENT_MAX_FILE_SIZE_MB;
import static eu.dnetlib.iis.wf.importer.ImportWorkflowRuntimeParameters.IMPORT_CONTENT_READ_TIMEOUT;
import static eu.dnetlib.iis.wf.importer.ImportWorkflowRuntimeParameters.IMPORT_CONTENT_OBJECT_STORE_S3_ENDPOINT;

import org.apache.hadoop.conf.Configuration;
import org.apache.log4j.Logger;

import com.amazonaws.ClientConfiguration;
import com.amazonaws.Protocol;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3Client;

import eu.dnetlib.iis.common.WorkflowRuntimeParameters;

/**
 * Encapsulates all content retrieval parameters.
 * @author mhorst
 *
 */
public class ContentRetrievalContext implements AutoCloseable {

    private static final Logger log = Logger.getLogger(ContentRetrievalContext.class);

    /**
     * Connection timeout.
     */
    private final int connectionTimeout;

    /**
     * Read timeout.
     */
    private final int readTimeout;
    
    /**
     * Maximum allowed file size expressed in KB.
     */
    private final long maxFileSizeKB;
    
    /**
     * Optional S3 client endpoint. 
     * 
     * To be set whenever environment is aware of S3 server existence.
     */
    private AmazonS3 s3Client;
    
    
    //------------------------ CONSTRUCTORS --------------------------
    
    public ContentRetrievalContext(Configuration cfg) {

        this(cfg.getInt(IMPORT_CONTENT_CONNECTION_TIMEOUT, 60000),
                cfg.getInt(IMPORT_CONTENT_READ_TIMEOUT, 60000),
                WorkflowRuntimeParameters.getIntegerParamValue(
                        IMPORT_CONTENT_MAX_FILE_SIZE_MB, cfg));

        // setting optional S3 context
        this.s3Client = initializeS3Client(cfg);
    }

    public ContentRetrievalContext(int connectionTimeout, int readTimeout, Integer maxFileSizeMB) {
        this.connectionTimeout = connectionTimeout;
        this.readTimeout = readTimeout;

        // handling maximum content size
        if (maxFileSizeMB != null) {
            this.maxFileSizeKB = 1024l * maxFileSizeMB;
        } else {
            this.maxFileSizeKB = Long.MAX_VALUE;
        }
    }
    
    //------------------------ GETTERS --------------------------

    public int getConnectionTimeout() {
        return connectionTimeout;
    }


    public int getReadTimeout() {
        return readTimeout;
    }


    public long getMaxFileSizeKB() {
        return maxFileSizeKB;
    }


    public AmazonS3 getS3Client() {
        return s3Client;
    }
    
    public void setS3Client(AmazonS3 s3Client) {
        this.s3Client = s3Client;
    }

    //------------------------ CLASS LIFECYCLE --------------------------

    /**
     * Releases the resources owned by this context: the S3 client and, with it, its HTTP connection
     * pool and idle-connection reaper thread. Executors are reused across many partitions, so a
     * client left behind by every partition would accumulate threads and sockets for the whole life
     * of the executor JVM.
     *
     * <p>Idempotent, and a no-op when no S3 client was created (no object store endpoint
     * configured).</p>
     */
    @Override
    public void close() {
        // the field is cleared before shutting down (claim then release): the context stops handing
        // out a client that is about to be dead, and a second/concurrent close() sees null and does
        // nothing instead of shutting the same client down twice. The local reference keeps the
        // instance reachable for the shutdown call itself.
        AmazonS3 client = s3Client;
        s3Client = null;
        if (client == null) {
            return;
        }
        try {
            client.shutdown();
        } catch (Exception e) {
            log.warn("unable to shut down the S3 client", e);
        }
    }

    //------------------------ PRIVATE --------------------------

    /**
     * Provides S3 client or null when context is unaware of S3 server.
     * 
     */
    private AmazonS3 initializeS3Client(Configuration cfg) {
        String endpointLocation = WorkflowRuntimeParameters.getParamValue(IMPORT_CONTENT_OBJECT_STORE_S3_ENDPOINT, cfg);
        if (endpointLocation != null) {
            return new AmazonS3Client(new HadoopBasedS3CredentialsProvider(cfg),
                    new ClientConfiguration().withConnectionTimeout(connectionTimeout).withSocketTimeout(readTimeout)
                            .withProtocol(Protocol.HTTPS)).withEndpoint(endpointLocation);
        } else {
            return null;
        }
    }
    
}
