package eu.dnetlib.iis.wf.transformers.collapsers;

import java.util.Collections;
import java.util.List;

import org.apache.avro.Schema.Field;
import org.apache.avro.specific.SpecificRecordBase;

/**
 * Selects the first record with the most non-null significant fields.
 */
public class BestFilledCollapser implements RecordCollapser {

    @Override
    public List<SpecificRecordBase> collapse(List<SpecificRecordBase> records, List<String> significantFields) {
        SpecificRecordBase best = records.get(0);
        int bestCount = filledFields(best, significantFields);
        for (int i = 1; i < records.size(); i++) {
            SpecificRecordBase candidate = records.get(i);
            int count = filledFields(candidate, significantFields);
            if (count > bestCount) {
                best = candidate;
                bestCount = count;
            }
        }
        return Collections.singletonList(best);
    }

    private static int filledFields(SpecificRecordBase record, List<String> fields) {
        int count = 0;
        for (Field field : record.getSchema().getFields()) {
            if ((fields == null || fields.contains(field.name())) && record.get(field.pos()) != null) {
                count++;
            }
        }
        return count;
    }
}
