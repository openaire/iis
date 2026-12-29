package eu.dnetlib.iis.wf.ingest.html;

import java.io.IOException;

import eu.dnetlib.iis.wf.ingest.DocumentTextIngestJob;

public class HtmlToPlaintextIngesterJob {

    public static void main(String[] args) throws IOException {
        DocumentTextIngestJob.run(args, HtmlToPlaintextIngester::extract);
    }
}
