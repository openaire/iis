package eu.dnetlib.iis.wf.ingest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import eu.dnetlib.iis.common.SlowTest;
import eu.dnetlib.iis.common.java.io.JsonUtils;
import eu.dnetlib.iis.common.utils.AvroTestUtils;
import eu.dnetlib.iis.metadataextraction.schemas.DocumentText;
import eu.dnetlib.iis.wf.ingest.html.HtmlToPlaintextIngesterJob;
import eu.dnetlib.iis.wf.ingest.webcrawl.fundings.WebcrawlFundingsIngesterJob;
import pl.edu.icm.sparkutils.test.SparkJobBuilder;
import pl.edu.icm.sparkutils.test.SparkJobExecutor;

@SlowTest
public class DocumentTextIngestJobsTest {

    private static final String HTML = "eu/dnetlib/iis/wf/ingest/html/plaintext/data/";
    private static final String FUNDINGS = "eu/dnetlib/iis/wf/ingest/webcrawl/fundings/data/";

    @TempDir
    Path workingDir;

    private final SparkJobExecutor executor = new SparkJobExecutor();

    @Test
    public void htmlJobConvertsOriginalAndMalformedFixturesAndReplacesOutput() throws Exception {
        List<DocumentText> input = new ArrayList<>(load(HTML + "html_document_text.json"));
        DocumentText malformed = load(HTML + "html_document_text_broken.json").get(0);
        malformed.setId("broken");
        input.add(malformed);
        input.add(document("nbsp", "<p>one&nbsp;two</p>"));
        input.add(document("empty", ""));

        List<DocumentText> expected = new ArrayList<>(load(HTML + "fulltext_document_text.json"));
        DocumentText malformedExpected = load(HTML + "fulltext_document_text_broken.json").get(0);
        malformedExpected.setId("broken");
        expected.add(malformedExpected);
        expected.add(document("nbsp", "onetwo"));
        expected.add(document("empty", ""));

        String inputPath = path("input");
        String outputPath = path("output");
        AvroTestUtils.createLocalAvroDataStore(input, inputPath);
        AvroTestUtils.createLocalAvroDataStore(List.of(document("old", "old")), outputPath);

        run(HtmlToPlaintextIngesterJob.class, inputPath, Path.of(outputPath).toUri().toString());

        List<DocumentText> actual = AvroTestUtils.readLocalAvroDataStore(outputPath);
        assertEquals(expected.size(), actual.size());
        assertEquals(byId(expected), byId(actual));
    }

    @Test
    public void fundingsJobExtractsFixturesAndSkipsInvalidOrEmptyRecords() throws Exception {
        List<DocumentText> input = new ArrayList<>(load(FUNDINGS + "wos_document_text.json"));
        DocumentText malformed = load(FUNDINGS + "wos_document_text_broken.json").get(0);
        malformed.setId("broken");
        input.add(malformed);
        input.add(document("blank", " \n "));
        input.add(document("no-funding", "<csvRecord><column name=\"FU\">not FX</column></csvRecord>"));
        input.add(document("blank-funding", "<csvRecord><column name=\"FX\"> </column></csvRecord>"));
        input.add(document("lowercase", "<csvRecord><column name=\"fx\">first &amp; second</column>"
                + "<column name=\"FX\">third</column></csvRecord>"));

        List<DocumentText> expected = new ArrayList<>(load(FUNDINGS + "fulltext_document_text.json"));
        expected.add(document("lowercase", "first & second\nthird"));

        String inputPath = path("input");
        String outputPath = path("output");
        AvroTestUtils.createLocalAvroDataStore(input, inputPath);
        Files.createDirectory(Path.of(outputPath));
        Files.writeString(Path.of(outputPath, "old"), "old");

        run(WebcrawlFundingsIngesterJob.class, inputPath, outputPath);

        List<DocumentText> actual = AvroTestUtils.readLocalAvroDataStore(outputPath);
        assertEquals(expected.size(), actual.size());
        assertEquals(byId(expected), byId(actual));
        assertTrue(Files.notExists(Path.of(outputPath, "old")));
    }

    @Test
    public void fundingsJobWritesReadableEmptyOutput() throws Exception {
        String inputPath = path("input");
        String outputPath = path("output");
        AvroTestUtils.createLocalAvroDataStore(Collections.emptyList(), inputPath, DocumentText.class);

        run(WebcrawlFundingsIngesterJob.class, inputPath, outputPath);

        assertTrue(AvroTestUtils.readLocalAvroDataStore(outputPath).isEmpty());
    }

    private void run(Class<?> jobClass, String input, String output) {
        executor.execute(SparkJobBuilder.create()
                .setMainClass(jobClass)
                .setMaster("local[2]")
                .setAppName(getClass().getName())
                .addJobProperty("spark.driver.host", "localhost")
                .addArg("-input", input)
                .addArg("-output", output)
                .build());
    }

    private String path(String name) {
        return workingDir.resolve(name).toString();
    }

    private static DocumentText document(String id, String text) {
        return DocumentText.newBuilder().setId(id).setText(text).build();
    }

    private static List<DocumentText> load(String path) {
        return JsonUtils.convertToList(path, DocumentText.SCHEMA$, DocumentText.class);
    }

    private static Map<String, String> byId(List<DocumentText> records) {
        return records.stream().collect(Collectors.toMap(
                record -> record.getId().toString(), record -> record.getText().toString()));
    }
}
