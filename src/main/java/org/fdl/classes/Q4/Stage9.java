package org.fdl.classes;

// codegenStageId=9
final class GeneratedIteratorForCodegenStage9 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private scala.collection.Iterator inputadapter_input_0;
    private org.apache.spark.sql.execution.joins.LongHashedRelation bhj_relation_0;
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] bhj_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[2];

    public GeneratedIteratorForCodegenStage9(Object[] references) {
        this.references = references;
    }

    public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;
        inputadapter_input_0 = inputs[0];

        bhj_relation_0 = ((org.apache.spark.sql.execution.joins.LongHashedRelation) ((org.apache.spark.broadcast.TorrentBroadcast) references[0] /* broadcast */).value()).asReadOnlyCopy();
        incPeakExecutionMemory(bhj_relation_0.estimatedSize());

        bhj_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(4, 32);
        bhj_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 32);

    }

    protected void processNext() throws java.io.IOException {
        while ( inputadapter_input_0.hasNext()) {
            InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();

            long inputadapter_value_0 = inputadapter_row_0.getLong(0);

            // generate join key for stream side

            // find matches from HashedRelation
            UnsafeRow bhj_buildRow_0 = false ? null: (UnsafeRow)bhj_relation_0.getValue(inputadapter_value_0);
            if (bhj_buildRow_0 != null) {
                {
                    ((org.apache.spark.sql.execution.metric.SQLMetric) references[1] /* numOutputRows */).add(1);

                    // common sub-expressions

                    boolean bhj_isNull_2 = bhj_buildRow_0.isNullAt(1);
                    UTF8String bhj_value_2 = bhj_isNull_2 ?
                            null : (bhj_buildRow_0.getUTF8String(1));
                    long inputadapter_value_1 = inputadapter_row_0.getLong(1);
                    bhj_mutableStateArray_0[1].reset();

                    bhj_mutableStateArray_0[1].zeroOutNullBytes();

                    if (bhj_isNull_2) {
                        bhj_mutableStateArray_0[1].setNullAt(0);
                    } else {
                        bhj_mutableStateArray_0[1].write(0, bhj_value_2);
                    }

                    bhj_mutableStateArray_0[1].write(1, inputadapter_value_0);

                    bhj_mutableStateArray_0[1].write(2, inputadapter_value_1);
                    append((bhj_mutableStateArray_0[1].getRow()));

                }
            }
            if (shouldStop()) return;
        }
    }

}

