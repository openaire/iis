package eu.dnetlib.iis.wf.ingest.webcrawl.fundings;

import java.io.IOException;

import eu.dnetlib.iis.wf.ingest.DocumentTextIngestJob;

public class WebcrawlFundingsIngesterJob {

    public static void main(String[] args) throws IOException {
        DocumentTextIngestJob.run(args, WebcrawlFundingsIngester::extract);
    }
}
