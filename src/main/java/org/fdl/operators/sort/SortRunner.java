package org.fdl.operators.sort;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import scala.collection.Iterator;

public class SortRunner {

    private StructType schema;

    public SortRunner(StructType schema) {
        this.schema = schema;
    }

//    public Iterator<InternalRow> sort() {
//        SortExec sortExec = new SortExec(
//                [],
//                false,
//                schema,
//                null
//        );
//
//        return null;
//    }
}
