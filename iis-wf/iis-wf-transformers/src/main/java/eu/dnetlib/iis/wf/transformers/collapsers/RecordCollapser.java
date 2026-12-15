package eu.dnetlib.iis.wf.transformers.collapsers;

import java.util.List;

import org.apache.avro.specific.SpecificRecordBase;

/**
 * Spark-compatible collapser invoked once for each blocking-field value.
 */
public interface RecordCollapser {

    List<? extends SpecificRecordBase> collapse(List<SpecificRecordBase> records, List<String> significantFields);
}
