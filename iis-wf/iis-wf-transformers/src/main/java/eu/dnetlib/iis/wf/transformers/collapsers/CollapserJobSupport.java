package eu.dnetlib.iis.wf.transformers.collapsers;

import java.io.IOException;

import org.apache.avro.Schema.Field;
import org.apache.avro.generic.IndexedRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;

import scala.Tuple2;

final class CollapserJobSupport {

    private CollapserJobSupport() {}

    static void validatePaths(Configuration conf, String... paths) throws IOException {
        Path[] qualified = new Path[paths.length];
        for (int i = 0; i < paths.length; i++) {
            Path path = new Path(paths[i]);
            qualified[i] = path.getFileSystem(conf).makeQualified(path);
            for (int j = 0; j < i; j++) {
                if (contains(qualified[i], qualified[j]) || contains(qualified[j], qualified[i])) {
                    throw new IllegalArgumentException("Input and output paths must not overlap: "
                            + qualified[i] + " and " + qualified[j]);
                }
            }
        }
    }

    private static boolean contains(Path parent, Path child) {
        for (Path current = child; current != null; current = current.getParent()) {
            if (parent.equals(current)) {
                return true;
            }
        }
        return false;
    }

    static <T extends IndexedRecord> JavaPairRDD<String, Iterable<T>> groupByField(
            JavaRDD<T> records, String fieldPath) {
        return records.mapToPair(record -> new Tuple2<>(blockingKey(record, fieldPath), record)).groupByKey();
    }

    static String blockingKey(IndexedRecord record, String fieldPath) {
        Object value = record;
        for (String part : fieldPath.split("\\.")) {
            if (!(value instanceof IndexedRecord)) {
                throw new IllegalArgumentException("Invalid or null blocking field: " + fieldPath);
            }
            IndexedRecord nested = (IndexedRecord) value;
            Field field = nested.getSchema().getField(part);
            if (field == null) {
                throw new IllegalArgumentException("Unknown blocking field: " + fieldPath);
            }
            value = nested.get(field.pos());
        }
        if (!(value instanceof CharSequence)) {
            throw new IllegalArgumentException("Blocking field must be a non-null string: " + fieldPath);
        }
        return value.toString();
    }
}
