package org.fdl.classes;

// codegenStageId=10
final class GeneratedIteratorForCodegenStage10 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private boolean hashAgg_initAgg_0;
    private org.apache.spark.unsafe.KVIterator hashAgg_mapIter_0;
    private org.apache.spark.sql.execution.UnsafeFixedWidthAggregationMap hashAgg_hashMap_0;
    private org.apache.spark.sql.execution.UnsafeKVExternalSorter hashAgg_sorter_0;
    private scala.collection.Iterator inputadapter_input_0;
    private boolean hashAgg_hashAgg_isNull_2_0;
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] hashAgg_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[4];

    public GeneratedIteratorForCodegenStage10(Object[] references) {
        this.references = references;
    }

    public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;

        inputadapter_input_0 = inputs[0];
        hashAgg_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 0);
        hashAgg_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 0);
        hashAgg_mutableStateArray_0[2] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 0);
        hashAgg_mutableStateArray_0[3] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);

    }

    private void hashAgg_doAggregateWithKeys_0() throws java.io.IOException {
        while ( inputadapter_input_0.hasNext()) {
            InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();

            long inputadapter_value_0 = inputadapter_row_0.getLong(0);
            boolean inputadapter_isNull_1 = inputadapter_row_0.isNullAt(1);
            long inputadapter_value_1 = inputadapter_isNull_1 ?
                    -1L : (inputadapter_row_0.getLong(1));
            long inputadapter_value_2 = inputadapter_row_0.getLong(2);

            hashAgg_doConsume_0(inputadapter_row_0, inputadapter_value_0, inputadapter_value_1, inputadapter_isNull_1, inputadapter_value_2);
            // shouldStop check is eliminated
        }

        hashAgg_mapIter_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).finishAggregate(hashAgg_hashMap_0, hashAgg_sorter_0, ((org.apache.spark.sql.execution.metric.SQLMetric) references[1] /* peakMemory */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[2] /* spillSize */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[3] /* avgHashProbe */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[4] /* numTasksFallBacked */));
    }

    private void hashAgg_doConsume_0(InternalRow inputadapter_row_0, long hashAgg_expr_0_0, long hashAgg_expr_1_0, boolean hashAgg_exprIsNull_1_0, long hashAgg_expr_2_0) throws java.io.IOException {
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

        hashAgg_hashAgg_isNull_2_0 = true;
        long hashAgg_value_2 = -1L;

        boolean hashAgg_isNull_3 = hashAgg_unsafeRowAggBuffer_0.isNullAt(0);
        long hashAgg_value_3 = hashAgg_isNull_3 ?
                -1L : (hashAgg_unsafeRowAggBuffer_0.getLong(0));

        if (!hashAgg_isNull_3 && (hashAgg_hashAgg_isNull_2_0 ||
                hashAgg_value_3 > hashAgg_value_2)) {
            hashAgg_hashAgg_isNull_2_0 = false;
            hashAgg_value_2 = hashAgg_value_3;
        }

        if (!hashAgg_exprIsNull_1_0 && (hashAgg_hashAgg_isNull_2_0 ||
                hashAgg_expr_1_0 > hashAgg_value_2)) {
            hashAgg_hashAgg_isNull_2_0 = false;
            hashAgg_value_2 = hashAgg_expr_1_0;
        }

        if (!hashAgg_hashAgg_isNull_2_0) {
            hashAgg_unsafeRowAggBuffer_0.setLong(0, hashAgg_value_2);
        } else {
            hashAgg_unsafeRowAggBuffer_0.setNullAt(0);
        }

        long hashAgg_value_6 = hashAgg_unsafeRowAggBuffer_0.getLong(1);

        long hashAgg_value_5 = -1L;

        hashAgg_value_5 = hashAgg_value_6 + hashAgg_expr_2_0;

        hashAgg_unsafeRowAggBuffer_0.setLong(1, hashAgg_value_5);

    }

    private void hashAgg_doAggregateWithKeysOutput_0(UnsafeRow hashAgg_keyTerm_0, UnsafeRow hashAgg_bufferTerm_0)
            throws java.io.IOException {
        ((org.apache.spark.sql.execution.metric.SQLMetric) references[5] /* numOutputRows */).add(1);

        long hashAgg_value_8 = hashAgg_keyTerm_0.getLong(0);
        boolean hashAgg_isNull_9 = hashAgg_bufferTerm_0.isNullAt(0);
        long hashAgg_value_9 = hashAgg_isNull_9 ?
                -1L : (hashAgg_bufferTerm_0.getLong(0));
        long hashAgg_value_10 = hashAgg_bufferTerm_0.getLong(1);

        do {
            boolean filter_value_0 = false;
            filter_value_0 = hashAgg_value_10 == 1L;
            if (!filter_value_0) continue;

            boolean filter_value_5 = !hashAgg_isNull_9;
            if (!filter_value_5) continue;

            ((org.apache.spark.sql.execution.metric.SQLMetric) references[6] /* numOutputRows */).add(1);

            // common sub-expressions

            hashAgg_mutableStateArray_0[3].reset();

            hashAgg_mutableStateArray_0[3].write(0, hashAgg_value_8);

            if (false) {
                hashAgg_mutableStateArray_0[3].setNullAt(1);
            } else {
                hashAgg_mutableStateArray_0[3].write(1, hashAgg_value_9);
            }
            append((hashAgg_mutableStateArray_0[3].getRow()));

        } while(false);

    }

    protected void processNext() throws java.io.IOException {
        if (!hashAgg_initAgg_0) {
            hashAgg_initAgg_0 = true;

            hashAgg_hashMap_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).createHashMap();
            long wholestagecodegen_beforeAgg_0 = System.nanoTime();
            hashAgg_doAggregateWithKeys_0();
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[7] /* aggTime */).add((System.nanoTime() - wholestagecodegen_beforeAgg_0) / 1000000);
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

}
