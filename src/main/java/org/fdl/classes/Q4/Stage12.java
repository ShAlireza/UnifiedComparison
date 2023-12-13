package org.fdl.classes.Q4;

// codegenStageId=12
final class GeneratedIteratorForCodegenStage12 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private boolean sort_needToSort_0;
    private org.apache.spark.sql.execution.UnsafeExternalRowSorter sort_sorter_0;
    private org.apache.spark.executor.TaskMetrics sort_metrics_0;
    private scala.collection.Iterator<UnsafeRow> sort_sortedIter_0;
    private boolean hashAgg_initAgg_0;
    private org.apache.spark.unsafe.KVIterator hashAgg_mapIter_0;
    private org.apache.spark.sql.execution.UnsafeFixedWidthAggregationMap hashAgg_hashMap_0;
    private org.apache.spark.sql.execution.UnsafeKVExternalSorter hashAgg_sorter_0;
    private scala.collection.Iterator inputadapter_input_0;
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] hashAgg_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[4];

    public GeneratedIteratorForCodegenStage12(Object[] references) {
        this.references = references;
    }

    public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;
        sort_needToSort_0 = true;
        sort_sorter_0 = ((org.apache.spark.sql.execution.SortExec) references[0] /* plan */).createSorter();
        sort_metrics_0 = org.apache.spark.TaskContext.get().taskMetrics();

        inputadapter_input_0 = inputs[0];
        hashAgg_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 0);
        hashAgg_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);
        hashAgg_mutableStateArray_0[2] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);
        hashAgg_mutableStateArray_0[3] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 0);

    }

    private void hashAgg_doAggregateWithKeys_0() throws java.io.IOException {
        while ( inputadapter_input_0.hasNext()) {
            InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();

            long inputadapter_value_0 = inputadapter_row_0.getLong(0);
            long inputadapter_value_1 = inputadapter_row_0.getLong(1);

            hashAgg_doConsume_0(inputadapter_row_0, inputadapter_value_0, inputadapter_value_1);
            // shouldStop check is eliminated
        }

        hashAgg_mapIter_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[1] /* plan */).finishAggregate(hashAgg_hashMap_0, hashAgg_sorter_0, ((org.apache.spark.sql.execution.metric.SQLMetric) references[2] /* peakMemory */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[3] /* spillSize */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[4] /* avgHashProbe */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[5] /* numTasksFallBacked */));
    }

    private void hashAgg_doConsume_0(InternalRow inputadapter_row_0, long hashAgg_expr_0_0, long hashAgg_expr_1_0) throws java.io.IOException {
        UnsafeRow hashAgg_unsafeRowAggBuffer_0 = null;

        // generate grouping key
        hashAgg_mutableStateArray_0[0].reset();

        hashAgg_mutableStateArray_0[0].write(0, hashAgg_expr_0_0);
        int hashAgg_unsafeRowKeyHash_0 = (hashAgg_mutableStateArray_0[0].getRow()).hashCode();
        if (true) {
            // try to get the buffer from hash map
            hashAgg_unsafeRowAggBuffer_0 =
                    hashAgg_hashMap_0.getAggregationBufferFromUnsafeRow((hashAgg_mutableStateArray_0[0].getRow()), hashAgg_unsafeRowKeyHash_0);
        }
        // Can't allocate buffer from the hash map. Spill the map and fallback to sort-based
        // aggregation after processing all input rows.
        if (hashAgg_unsafeRowAggBuffer_0 == null) {
            if (hashAgg_sorter_0 == null) {
                hashAgg_sorter_0 = hashAgg_hashMap_0.destructAndCreateExternalSorter();
            } else {
                hashAgg_sorter_0.merge(hashAgg_hashMap_0.destructAndCreateExternalSorter());
            }

            // the hash map had be spilled, it should have enough memory now,
            // try to allocate buffer again.
            hashAgg_unsafeRowAggBuffer_0 = hashAgg_hashMap_0.getAggregationBufferFromUnsafeRow(
                    (hashAgg_mutableStateArray_0[0].getRow()), hashAgg_unsafeRowKeyHash_0);
            if (hashAgg_unsafeRowAggBuffer_0 == null) {
                // failed to allocate the first page
                throw new org.apache.spark.memory.SparkOutOfMemoryError("No enough memory for aggregation");
            }
        }

        // common sub-expressions

        // evaluate aggregate functions and update aggregation buffers

        long hashAgg_value_3 = hashAgg_unsafeRowAggBuffer_0.getLong(0);

        long hashAgg_value_2 = -1L;

        hashAgg_value_2 = hashAgg_value_3 + hashAgg_expr_1_0;

        hashAgg_unsafeRowAggBuffer_0.setLong(0, hashAgg_value_2);

    }

    private void sort_addToSorter_0() throws java.io.IOException {
        if (!hashAgg_initAgg_0) {
            hashAgg_initAgg_0 = true;

            hashAgg_hashMap_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[1] /* plan */).createHashMap();
            long sort_beforeAgg_0 = System.nanoTime();
            hashAgg_doAggregateWithKeys_0();
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[8] /* aggTime */).add((System.nanoTime() - sort_beforeAgg_0) / 1000000);
        }
        // output the result

        while ( hashAgg_mapIter_0.next()) {
            UnsafeRow hashAgg_aggKey_0 = (UnsafeRow) hashAgg_mapIter_0.getKey();
            UnsafeRow hashAgg_aggBuffer_0 = (UnsafeRow) hashAgg_mapIter_0.getValue();
            hashAgg_doAggregateWithKeysOutput_0(hashAgg_aggKey_0, hashAgg_aggBuffer_0);
            if (shouldStop()) return;
        }
        hashAgg_mapIter_0.close();
        if (hashAgg_sorter_0 == null) {
            hashAgg_hashMap_0.free();
        }

    }

    private void hashAgg_doAggregateWithKeysOutput_0(UnsafeRow hashAgg_keyTerm_0, UnsafeRow hashAgg_bufferTerm_0)
            throws java.io.IOException {
        ((org.apache.spark.sql.execution.metric.SQLMetric) references[6] /* numOutputRows */).add(1);

        long hashAgg_value_5 = hashAgg_keyTerm_0.getLong(0);
        long hashAgg_value_6 = hashAgg_bufferTerm_0.getLong(0);

        do {
            boolean filter_value_0 = false;
            filter_value_0 = hashAgg_value_6 > 1L;
            if (!filter_value_0) continue;

            ((org.apache.spark.sql.execution.metric.SQLMetric) references[7] /* numOutputRows */).add(1);

            // common sub-expressions

            hashAgg_mutableStateArray_0[3].reset();

            hashAgg_mutableStateArray_0[3].write(0, hashAgg_value_5);
            sort_sorter_0.insertRow((UnsafeRow)(hashAgg_mutableStateArray_0[3].getRow()));

        } while(false);

    }

    protected void processNext() throws java.io.IOException {
        if (sort_needToSort_0) {
            long sort_spillSizeBefore_0 = sort_metrics_0.memoryBytesSpilled();
            sort_addToSorter_0();
            sort_sortedIter_0 = sort_sorter_0.sort();
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[11] /* sortTime */).add(sort_sorter_0.getSortTimeNanos() / 1000000);
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[9] /* peakMemory */).add(sort_sorter_0.getPeakMemoryUsage());
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[10] /* spillSize */).add(sort_metrics_0.memoryBytesSpilled() - sort_spillSizeBefore_0);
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

