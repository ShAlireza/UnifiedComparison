package org.fdl.classes;

// codegenStageId=11
final class GeneratedIteratorForCodegenStage11 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private boolean sort_needToSort_0;
    private org.apache.spark.sql.execution.UnsafeExternalRowSorter sort_sorter_0;
    private org.apache.spark.executor.TaskMetrics sort_metrics_0;
    private scala.collection.Iterator<UnsafeRow> sort_sortedIter_0;
    private scala.collection.Iterator inputadapter_input_0;
    private org.apache.spark.sql.execution.joins.LongHashedRelation bhj_relation_0;
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] bhj_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[2];

    public GeneratedIteratorForCodegenStage11(Object[] references) {
        this.references = references;
    }

    public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;
        sort_needToSort_0 = true;
        sort_sorter_0 = ((org.apache.spark.sql.execution.SortExec) references[0] /* plan */).createSorter();
        sort_metrics_0 = org.apache.spark.TaskContext.get().taskMetrics();

        inputadapter_input_0 = inputs[0];

        bhj_relation_0 = ((org.apache.spark.sql.execution.joins.LongHashedRelation) ((org.apache.spark.broadcast.TorrentBroadcast) references[1] /* broadcast */).value()).asReadOnlyCopy();
        incPeakExecutionMemory(bhj_relation_0.estimatedSize());

        bhj_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(4, 32);
        bhj_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 32);

    }

    private void sort_addToSorter_0() throws java.io.IOException {
        while ( inputadapter_input_0.hasNext()) {
            InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();

            long inputadapter_value_0 = inputadapter_row_0.getLong(0);

            bhj_doConsume_0(inputadapter_row_0, inputadapter_value_0);
            // shouldStop check is eliminated
        }

    }

    private void bhj_doConsume_0(InternalRow inputadapter_row_0, long bhj_expr_0_0) throws java.io.IOException {
        // generate join key for stream side

        // find matches from HashRelation
        scala.collection.Iterator bhj_matches_0 = false ?
                null : (scala.collection.Iterator)bhj_relation_0.get(bhj_expr_0_0);
        if (bhj_matches_0 != null) {
            while (bhj_matches_0.hasNext()) {
                UnsafeRow bhj_buildRow_0 = (UnsafeRow) bhj_matches_0.next();
                {
                    ((org.apache.spark.sql.execution.metric.SQLMetric) references[2] /* numOutputRows */).add(1);

                    // common sub-expressions

                    boolean bhj_isNull_1 = bhj_buildRow_0.isNullAt(0);
                    UTF8String bhj_value_1 = bhj_isNull_1 ?
                            null : (bhj_buildRow_0.getUTF8String(0));
                    long bhj_value_2 = bhj_buildRow_0.getLong(1);
                    long bhj_value_3 = bhj_buildRow_0.getLong(2);
                    bhj_mutableStateArray_0[1].reset();

                    bhj_mutableStateArray_0[1].zeroOutNullBytes();

                    if (bhj_isNull_1) {
                        bhj_mutableStateArray_0[1].setNullAt(0);
                    } else {
                        bhj_mutableStateArray_0[1].write(0, bhj_value_1);
                    }

                    bhj_mutableStateArray_0[1].write(1, bhj_value_2);

                    bhj_mutableStateArray_0[1].write(2, bhj_value_3);
                    sort_sorter_0.insertRow((UnsafeRow)(bhj_mutableStateArray_0[1].getRow()));

                }
            }
        }

    }

    protected void processNext() throws java.io.IOException {
        if (sort_needToSort_0) {
            long sort_spillSizeBefore_0 = sort_metrics_0.memoryBytesSpilled();
            sort_addToSorter_0();
            sort_sortedIter_0 = sort_sorter_0.sort();
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[5] /* sortTime */).add(sort_sorter_0.getSortTimeNanos() / 1000000);
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[3] /* peakMemory */).add(sort_sorter_0.getPeakMemoryUsage());
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[4] /* spillSize */).add(sort_metrics_0.memoryBytesSpilled() - sort_spillSizeBefore_0);
            sort_metrics_0.incPeakExecutionMemory(sort_sorter_0.getPeakMemoryUsage());
            sort_needToSort_0 = false;
        }

        while ( sort_sortedIter_0.hasNext()) {
            UnsafeRow sort_outputRow_0 = (UnsafeRow)sort_sortedIter_0.next();

            append(sort_outputRow_0);

            if (shouldStop()) return;
        }
    }

}

