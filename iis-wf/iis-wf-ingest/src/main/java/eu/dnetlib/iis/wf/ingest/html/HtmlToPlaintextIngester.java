package eu.dnetlib.iis.wf.ingest.html;

import java.io.IOException;

import org.apache.avro.mapred.AvroKey;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.log4j.Logger;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.safety.Whitelist;

import eu.dnetlib.iis.metadataextraction.schemas.DocumentText;

/**
 * Module ingesting plain text from HTML document.
 * 
 * @author mhorst
 */
public class HtmlToPlaintextIngester extends Mapper<AvroKey<DocumentText>, NullWritable, AvroKey<DocumentText>, NullWritable> {

    private static final Logger log = Logger.getLogger(HtmlToPlaintextIngester.class);

    private static final Document.OutputSettings outputSettings = new Document.OutputSettings().prettyPrint(false);

    @Override
    protected void map(AvroKey<DocumentText> key, NullWritable value, Context context)
            throws IOException, InterruptedException {
        DocumentText output = extract(key.datum());
        if (output != null) {
            context.write(new AvroKey<DocumentText>(output), NullWritable.get());
        }
    }

    static DocumentText extract(DocumentText htmlText) {
        if (htmlText.getText() == null) {
            log.error("Cannot extract text from html document with null text: " + htmlText.getId());
            return null;
        }
        return DocumentText.newBuilder()
                .setId(htmlText.getId())
                .setText(cleanNoMarkup(htmlText.getText().toString()))
                .build();
    }

    private static String cleanNoMarkup(String input) {
        return Jsoup.clean(input, "", Whitelist.none(), outputSettings).replace("&nbsp;", "");
    }
}
