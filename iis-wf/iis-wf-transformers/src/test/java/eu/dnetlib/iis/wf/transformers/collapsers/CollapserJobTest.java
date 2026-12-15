package eu.dnetlib.iis.wf.transformers.collapsers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.avro.specific.SpecificRecordBase;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import eu.dnetlib.iis.common.SlowTest;
import eu.dnetlib.iis.common.citations.schemas.Citation;
import eu.dnetlib.iis.common.schemas.ReportEntry;
import eu.dnetlib.iis.common.schemas.ReportEntryType;
import eu.dnetlib.iis.common.utils.AvroTestUtils;
import eu.dnetlib.iis.importer.schemas.DocumentMetadata;
import pl.edu.icm.sparkutils.test.SparkJobBuilder;
import pl.edu.icm.sparkutils.test.SparkJobExecutor;

@SlowTest
public class CollapserJobTest {

    @TempDir
    Path workingDir;

    private final SparkJobExecutor executor = new SparkJobExecutor();

    @Test
    public void basicJobSelectsByConfiguredFieldsAndReplacesOldOutput() throws Exception {
        String input = path("input");
        String output = path("output");
        DocumentMetadata first = CollapserTest.metadata("id-1", "title", null, "publisher");
        DocumentMetadata best = CollapserTest.metadata("id-1", null, 2020, null);
        DocumentMetadata other = CollapserTest.metadata("id-2", "other", null, null);
        AvroTestUtils.createLocalAvroDataStore(List.of(first, best, other), input);
        AvroTestUtils.createLocalAvroDataStore(List.of(first), output);

        executor.execute(job(BasicCollapserJob.class)
                .addArg("-input", input).addArg("-output", output)
                .addArg("-schemaClass", DocumentMetadata.class.getName())
                .addArg("-blockingField", "id").addArg("-significantFields", "year")
                .build());

        List<DocumentMetadata> result = AvroTestUtils.readLocalAvroDataStore(output);
        assertEquals(2, result.size());
        assertTrue(result.contains(best));
        assertTrue(result.contains(other));
    }

    @Test
    public void basicJobDefaultsToAllSignificantFields() throws Exception {
        String input = path("input");
        String output = path("output");
        DocumentMetadata best = CollapserTest.metadata("id", "title", null, "publisher");
        DocumentMetadata other = CollapserTest.metadata("id", null, 2020, null);
        AvroTestUtils.createLocalAvroDataStore(List.of(best, other), input);

        executor.execute(job(BasicCollapserJob.class)
                .addArg("-input", input).addArg("-output", output)
                .addArg("-schemaClass", DocumentMetadata.class.getName()).addArg("-blockingField", "id").build());

        assertEquals(List.of(best), AvroTestUtils.readLocalAvroDataStore(output));
    }

    @Test
    public void basicJobSupportsCustomCollapsersAndNestedBlockingField() throws Exception {
        String input = path("input");
        String output = path("output");
        Citation first = CollapserTest.citation("doc1", 1, "a", "target", 0.5f, Map.of());
        Citation second = CollapserTest.citation("doc2", 2, "b", "target", 0.7f, Map.of());
        AvroTestUtils.createLocalAvroDataStore(List.of(first, second), input);

        executor.execute(job(BasicCollapserJob.class)
                .addArg("-input", input).addArg("-output", output)
                .addArg("-schemaClass", Citation.class.getName())
                .addArg("-blockingField", "entry.destinationDocumentId")
                .addArg("-recordCollapser", KeepAllCollapser.class.getName())
                .build());

        List<Citation> result = AvroTestUtils.readLocalAvroDataStore(output);
        assertEquals(2, result.size());
        assertTrue(result.contains(first));
        assertTrue(result.contains(second));
    }

    @Test
    public void citationJobMergesAndReportsDeduplicatedRecords() throws Exception {
        String input = path("input");
        String output = path("output");
        String report = path("report");
        AvroTestUtils.createLocalAvroDataStore(List.of(
                CollapserTest.citation("doc1", 1, "text", null, null, Map.of("doi", "d")),
                CollapserTest.citation("doc1", 1, null, "target1", 0.8f, Map.of("pmid", "p")),
                CollapserTest.citation("doc1", 2, "", null, null, Map.of()),
                CollapserTest.citation("doc2", 1, " ", "target2", 0.9f, Map.of()),
                CollapserTest.citation("doc2", 2, "another", "target3", 0.7f, Map.of()),
                CollapserTest.citation("doc3", 1, "", null, null, Map.of())), input);
        Files.createDirectory(Path.of(report));
        Files.writeString(Path.of(report, "old"), "old");

        executor.execute(job(CitationCollapserJob.class)
                .addArg("-input", input).addArg("-output", output).addArg("-outputReport", report).build());

        List<Citation> result = AvroTestUtils.readLocalAvroDataStore(output);
        assertEquals(5, result.size());
        Citation merged = result.stream().filter(c -> c.getSourceDocumentId().toString().equals("doc1")
                && c.getEntry().getPosition() == 1).findFirst().orElseThrow();
        assertEquals("text", merged.getEntry().getRawText().toString());
        assertEquals("target1", merged.getEntry().getDestinationDocumentId().toString());
        assertEquals(0.8f, merged.getEntry().getConfidenceLevel());
        assertEquals(2, merged.getEntry().getExternalDestinationDocumentIds().size());
        assertTrue(result.containsAll(List.of(
                CollapserTest.citation("doc1", 1, "text", "target1", 0.8f, Map.of("doi", "d", "pmid", "p")),
                CollapserTest.citation("doc1", 2, "", null, null, Map.of()),
                CollapserTest.citation("doc2", 1, " ", "target2", 0.9f, Map.of()),
                CollapserTest.citation("doc2", 2, "another", "target3", 0.7f, Map.of()),
                CollapserTest.citation("doc3", 1, "", null, null, Map.of()))));
        assertReport(report, Map.of(
                "processing.citationTextExtraction.citations", "2",
                "processing.citationTextExtraction.docs", "2",
                "processing.citationMatching.citDocReferences.deduped", "3",
                "processing.citationMatching.docs.deduped", "2"));
    }

    @Test
    public void citationJobWritesZeroReportForEmptyInput() throws Exception {
        String input = path("input");
        String output = path("output");
        String report = path("report");
        AvroTestUtils.createLocalAvroDataStore(Collections.emptyList(), input, Citation.class);

        executor.execute(job(CitationCollapserJob.class)
                .addArg("-input", input).addArg("-output", output).addArg("-outputReport", report).build());

        assertTrue(AvroTestUtils.readLocalAvroDataStore(output).isEmpty());
        assertReport(report, Map.of(
                "processing.citationTextExtraction.citations", "0",
                "processing.citationTextExtraction.docs", "0",
                "processing.citationMatching.citDocReferences.deduped", "0",
                "processing.citationMatching.docs.deduped", "0"));
    }

    private SparkJobBuilder job(Class<?> mainClass) {
        return SparkJobBuilder.create().setMainClass(mainClass).setMaster("local[2]")
                .setAppName(getClass().getName()).addJobProperty("spark.driver.host", "localhost");
    }

    private String path(String name) {
        return workingDir.resolve(name).toString();
    }

    private static void assertReport(String path, Map<String, String> expected) throws Exception {
        List<ReportEntry> entries = AvroTestUtils.readLocalAvroDataStore(path);
        assertEquals(4, entries.size());
        assertTrue(entries.stream().allMatch(entry -> entry.getType() == ReportEntryType.COUNTER));
        assertEquals(expected, entries.stream().collect(Collectors.toMap(
                entry -> entry.getKey().toString(), entry -> entry.getValue().toString())));
    }

    public static class KeepAllCollapser implements RecordCollapser {
        @Override
        public List<SpecificRecordBase> collapse(List<SpecificRecordBase> records, List<String> significantFields) {
            return records;
        }
    }
}
