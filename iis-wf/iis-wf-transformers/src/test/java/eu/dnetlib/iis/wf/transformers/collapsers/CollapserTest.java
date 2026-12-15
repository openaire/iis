package eu.dnetlib.iis.wf.transformers.collapsers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.avro.specific.SpecificRecordBase;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

import eu.dnetlib.iis.common.citations.schemas.Citation;
import eu.dnetlib.iis.common.citations.schemas.CitationEntry;
import eu.dnetlib.iis.importer.schemas.DocumentMetadata;
import eu.dnetlib.iis.importer.schemas.PublicationType;

public class CollapserTest {

    @Test
    public void selectsBySignificantFieldsAndKeepsFirstOnTie() {
        DocumentMetadata first = metadata("id", "title", null, "publisher");
        DocumentMetadata second = metadata("id", null, 2020, null);
        BestFilledCollapser collapser = new BestFilledCollapser();
        List<SpecificRecordBase> records = List.of(first, second);

        assertEquals(first, collapser.collapse(records, null).get(0));
        assertEquals(second, collapser.collapse(records, List.of("year")).get(0));
        assertEquals(first, collapser.collapse(records, List.of("id")).get(0));
    }

    @Test
    public void extractsNestedStringBlockingFieldsAndRejectsInvalidValues() {
        Citation citation = citation("doc", 1, "text", "target", 0.8f, Map.of());
        assertEquals("target", CollapserJobSupport.blockingKey(citation, "entry.destinationDocumentId"));
        assertThrows(IllegalArgumentException.class,
                () -> CollapserJobSupport.blockingKey(citation, "entry.unknown"));
        assertThrows(IllegalArgumentException.class,
                () -> CollapserJobSupport.blockingKey(citation, "entry.position"));
        citation.getEntry().setDestinationDocumentId(null);
        assertThrows(IllegalArgumentException.class,
                () -> CollapserJobSupport.blockingKey(citation, "entry.destinationDocumentId"));
    }

    @Test
    public void rejectsOverlappingInputAndOutputPaths() throws Exception {
        Configuration conf = new Configuration();
        CollapserJobSupport.validatePaths(conf, "/tmp/input", "/tmp/output", "/tmp/report");
        assertThrows(IllegalArgumentException.class,
                () -> CollapserJobSupport.validatePaths(conf, "/tmp/input", "/tmp/input/child"));
        assertThrows(IllegalArgumentException.class,
                () -> CollapserJobSupport.validatePaths(conf, "/tmp/input", "/tmp/output", "/tmp/output/report"));
    }

    @Test
    public void mergesCitationFieldsForEachPositionInInputOrder() {
        List<Citation> citations = new ArrayList<>();
        citations.add(citation("doc", 1, "first", "low", 0.3f, Map.of("doi", "old")));
        citations.add(citation("doc", 1, "last", "high", 0.9f, Map.of("doi", "new", "pmid", "p")));
        citations.add(citation("doc", 1, "", "ignored", null, Map.of()));
        citations.add(citation("doc", 2, null, null, null, Map.of()));

        List<Citation> result = CitationCollapserJob.collapse(citations);
        Citation first = result.stream().filter(c -> c.getEntry().getPosition() == 1).findFirst().orElseThrow();
        assertEquals(2, result.size());
        assertEquals("high", first.getEntry().getDestinationDocumentId().toString());
        assertEquals(0.9f, first.getEntry().getConfidenceLevel());
        assertEquals("last", first.getEntry().getRawText().toString());
        assertEquals("new", first.getEntry().getExternalDestinationDocumentIds().get("doi").toString());
        assertEquals("p", first.getEntry().getExternalDestinationDocumentIds().get("pmid").toString());
    }

    static DocumentMetadata metadata(String id, String title, Integer year, String publisher) {
        return DocumentMetadata.newBuilder().setId(id).setTitle(title).setYear(year).setPublisher(publisher)
                .setPublicationType(PublicationType.newBuilder().build()).build();
    }

    static Citation citation(String source, int position, String text, String destination, Float confidence,
            Map<CharSequence, CharSequence> ids) {
        return Citation.newBuilder().setSourceDocumentId(source).setEntry(CitationEntry.newBuilder()
                .setPosition(position).setRawText(text).setDestinationDocumentId(destination)
                .setConfidenceLevel(confidence).setExternalDestinationDocumentIds(new HashMap<>(ids)).build()).build();
    }
}
