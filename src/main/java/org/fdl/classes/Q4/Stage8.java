package org.fdl.classes;

// codegenStageId=8
final class GeneratedIteratorForCodegenStage8 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private boolean hashAgg_initAgg_0;
    private boolean hashAgg_bufIsNull_0;
    private long hashAgg_bufValue_0;
    private boolean hashAgg_bufIsNull_1;
    private long hashAgg_bufValue_1;
    private hashAgg_FastHashMap_0 hashAgg_fastHashMap_0;
    private org.apache.spark.unsafe.KVIterator<UnsafeRow, UnsafeRow> hashAgg_fastHashMapIter_0;
    private org.apache.spark.unsafe.KVIterator hashAgg_mapIter_0;
    private org.apache.spark.sql.execution.UnsafeFixedWidthAggregationMap hashAgg_hashMap_0;
    private org.apache.spark.sql.execution.UnsafeKVExternalSorter hashAgg_sorter_0;
    private boolean hashAgg_initAgg_1;
    private boolean hashAgg_bufIsNull_2;
    private long hashAgg_bufValue_2;
    private hashAgg_FastHashMap_1 hashAgg_fastHashMap_1;
    private org.apache.spark.unsafe.KVIterator<UnsafeRow, UnsafeRow> hashAgg_fastHashMapIter_1;
    private org.apache.spark.unsafe.KVIterator hashAgg_mapIter_1;
    private org.apache.spark.sql.execution.UnsafeFixedWidthAggregationMap hashAgg_hashMap_1;
    private org.apache.spark.sql.execution.UnsafeKVExternalSorter hashAgg_sorter_1;
    private scala.collection.Iterator inputadapter_input_0;
    private boolean hashAgg_hashAgg_isNull_7_0;
    private boolean hashAgg_hashAgg_isNull_24_0;
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] hashAgg_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[5];

    public GeneratedIteratorForCodegenStage8(Object[] references) {
        this.references = references;
    }

    public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;

        inputadapter_input_0 = inputs[0];
        hashAgg_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);
        hashAgg_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 0);
        hashAgg_mutableStateArray_0[2] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 0);
        hashAgg_mutableStateArray_0[3] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 0);
        hashAgg_mutableStateArray_0[4] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 0);

    }

    public class hashAgg_FastHashMap_0 {
        private org.apache.spark.sql.catalyst.expressions.RowBasedKeyValueBatch batch;
        private int[] buckets;
        private int capacity = 1 << 16;
        private double loadFactor = 0.5;
        private int numBuckets = (int) (capacity / loadFactor);
        private int maxSteps = 2;
        private int numRows = 0;
        private Object emptyVBase;
        private long emptyVOff;
        private int emptyVLen;
        private boolean isBatchFull = false;
        private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter agg_rowWriter;

        public hashAgg_FastHashMap_0(
                org.apache.spark.memory.TaskMemoryManager taskMemoryManager,
                InternalRow emptyAggregationBuffer) {
            batch = org.apache.spark.sql.catalyst.expressions.RowBasedKeyValueBatch
                    .allocate(((org.apache.spark.sql.types.StructType) references[1] /* keySchemaTerm */), ((org.apache.spark.sql.types.StructType) references[2] /* valueSchemaTerm */), taskMemoryManager, capacity);

            final UnsafeProjection valueProjection = UnsafeProjection.create(((org.apache.spark.sql.types.StructType) references[2] /* valueSchemaTerm */));
            final byte[] emptyBuffer = valueProjection.apply(emptyAggregationBuffer).getBytes();

            emptyVBase = emptyBuffer;
            emptyVOff = Platform.BYTE_ARRAY_OFFSET;
            emptyVLen = emptyBuffer.length;

            agg_rowWriter = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(
                    1, 0);

            buckets = new int[numBuckets];
            java.util.Arrays.fill(buckets, -1);
        }

        public org.apache.spark.sql.catalyst.expressions.UnsafeRow findOrInsert(long hashAgg_key_0) {
            long h = hash(hashAgg_key_0);
            int step = 0;
            int idx = (int) h & (numBuckets - 1);
            while (step < maxSteps) {
                // Return bucket index if it's either an empty slot or already contains the key
                if (buckets[idx] == -1) {
                    if (numRows < capacity && !isBatchFull) {
                        agg_rowWriter.reset();

                        agg_rowWriter.write(0, hashAgg_key_0);
                        org.apache.spark.sql.catalyst.expressions.UnsafeRow agg_result
                                = agg_rowWriter.getRow();
                        Object kbase = agg_result.getBaseObject();
                        long koff = agg_result.getBaseOffset();
                        int klen = agg_result.getSizeInBytes();

                        UnsafeRow vRow
                                = batch.appendRow(kbase, koff, klen, emptyVBase, emptyVOff, emptyVLen);
                        if (vRow == null) {
                            isBatchFull = true;
                        } else {
                            buckets[idx] = numRows++;
                        }
                        return vRow;
                    } else {
                        // No more space
                        return null;
                    }
                } else if (equals(idx, hashAgg_key_0)) {
                    return batch.getValueRow(buckets[idx]);
                }
                idx = (idx + 1) & (numBuckets - 1);
                step++;
            }
            // Didn't find it
            return null;
        }

        private boolean equals(int idx, long hashAgg_key_0) {
            UnsafeRow row = batch.getKeyRow(buckets[idx]);
            return (row.getLong(0) == hashAgg_key_0);
        }

        private long hash(long hashAgg_key_0) {
            long hashAgg_hash_0 = 0;

            long hashAgg_result_0 = hashAgg_key_0;
            hashAgg_hash_0 = (hashAgg_hash_0 ^ (0x9e3779b9)) + hashAgg_result_0 + (hashAgg_hash_0 << 6) + (hashAgg_hash_0 >>> 2);

            return hashAgg_hash_0;
        }

        public org.apache.spark.unsafe.KVIterator<UnsafeRow, UnsafeRow> rowIterator() {
            return batch.rowIterator();
        }

        public void close() {
            batch.close();
        }

    }

    public class hashAgg_FastHashMap_1 {
        private org.apache.spark.sql.catalyst.expressions.RowBasedKeyValueBatch batch;
        private int[] buckets;
        private int capacity = 1 << 16;
        private double loadFactor = 0.5;
        private int numBuckets = (int) (capacity / loadFactor);
        private int maxSteps = 2;
        private int numRows = 0;
        private Object emptyVBase;
        private long emptyVOff;
        private int emptyVLen;
        private boolean isBatchFull = false;
        private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter agg_rowWriter;

        public hashAgg_FastHashMap_1(
                org.apache.spark.memory.TaskMemoryManager taskMemoryManager,
                InternalRow emptyAggregationBuffer) {
            batch = org.apache.spark.sql.catalyst.expressions.RowBasedKeyValueBatch
                    .allocate(((org.apache.spark.sql.types.StructType) references[8] /* keySchemaTerm */), ((org.apache.spark.sql.types.StructType) references[9] /* valueSchemaTerm */), taskMemoryManager, capacity);

            final UnsafeProjection valueProjection = UnsafeProjection.create(((org.apache.spark.sql.types.StructType) references[9] /* valueSchemaTerm */));
            final byte[] emptyBuffer = valueProjection.apply(emptyAggregationBuffer).getBytes();

            emptyVBase = emptyBuffer;
            emptyVOff = Platform.BYTE_ARRAY_OFFSET;
            emptyVLen = emptyBuffer.length;

            agg_rowWriter = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(
                    2, 0);

            buckets = new int[numBuckets];
            java.util.Arrays.fill(buckets, -1);
        }

        public org.apache.spark.sql.catalyst.expressions.UnsafeRow findOrInsert(long hashAgg_key_1, long hashAgg_key_2) {
            long h = hash(hashAgg_key_1, hashAgg_key_2);
            int step = 0;
            int idx = (int) h & (numBuckets - 1);
            while (step < maxSteps) {
                // Return bucket index if it's either an empty slot or already contains the key
                if (buckets[idx] == -1) {
                    if (numRows < capacity && !isBatchFull) {
                        agg_rowWriter.reset();

                        agg_rowWriter.write(0, hashAgg_key_1);
                        agg_rowWriter.write(1, hashAgg_key_2);
                        org.apache.spark.sql.catalyst.expressions.UnsafeRow agg_result
                                = agg_rowWriter.getRow();
                        Object kbase = agg_result.getBaseObject();
                        long koff = agg_result.getBaseOffset();
                        int klen = agg_result.getSizeInBytes();

                        UnsafeRow vRow
                                = batch.appendRow(kbase, koff, klen, emptyVBase, emptyVOff, emptyVLen);
                        if (vRow == null) {
                            isBatchFull = true;
                        } else {
                            buckets[idx] = numRows++;
                        }
                        return vRow;
                    } else {
                        // No more space
                        return null;
                    }
                } else if (equals(idx, hashAgg_key_1, hashAgg_key_2)) {
                    return batch.getValueRow(buckets[idx]);
                }
                idx = (idx + 1) & (numBuckets - 1);
                step++;
            }
            // Didn't find it
            return null;
        }

        private boolean equals(int idx, long hashAgg_key_1, long hashAgg_key_2) {
            UnsafeRow row = batch.getKeyRow(buckets[idx]);
            return (row.getLong(0) == hashAgg_key_1) && (row.getLong(1) == hashAgg_key_2);
        }

        private long hash(long hashAgg_key_1, long hashAgg_key_2) {
            long hashAgg_hash_1 = 0;

            long hashAgg_result_1 = hashAgg_key_1;
            hashAgg_hash_1 = (hashAgg_hash_1 ^ (0x9e3779b9)) + hashAgg_result_1 + (hashAgg_hash_1 << 6) + (hashAgg_hash_1 >>> 2);

            long hashAgg_result_2 = hashAgg_key_2;
            hashAgg_hash_1 = (hashAgg_hash_1 ^ (0x9e3779b9)) + hashAgg_result_2 + (hashAgg_hash_1 << 6) + (hashAgg_hash_1 >>> 2);

            return hashAgg_hash_1;
        }

        public org.apache.spark.unsafe.KVIterator<UnsafeRow, UnsafeRow> rowIterator() {
            return batch.rowIterator();
        }

        public void close() {
            batch.close();
        }

    }

    private void hashAgg_doConsume_1(long hashAgg_expr_0_1, long hashAgg_expr_1_1, long hashAgg_expr_2_1, boolean hashAgg_exprIsNull_2_1) throws java.io.IOException {
        UnsafeRow hashAgg_unsafeRowAggBuffer_1 = null;
        UnsafeRow hashAgg_fastAggBuffer_1 = null;

        if (!false) {
            hashAgg_fastAggBuffer_1 = hashAgg_fastHashMap_0.findOrInsert(
                    hashAgg_expr_0_1);
        }
        // Cannot find the key in fast hash map, try regular hash map.
        if (hashAgg_fastAggBuffer_1 == null) {
            // generate grouping key
            hashAgg_mutableStateArray_0[3].reset();

            hashAgg_mutableStateArray_0[3].write(0, hashAgg_expr_0_1);
            int hashAgg_unsafeRowKeyHash_1 = (hashAgg_mutableStateArray_0[3].getRow()).hashCode();
            if (true) {
                // try to get the buffer from hash map
                hashAgg_unsafeRowAggBuffer_1 =
                        hashAgg_hashMap_0.getAggregationBufferFromUnsafeRow((hashAgg_mutableStateArray_0[3].getRow()), hashAgg_unsafeRowKeyHash_1);
            }
            // Can't allocate buffer from the hash map. Spill the map and fallback to sort-based
            // aggregation after processing all input rows.
            if (hashAgg_unsafeRowAggBuffer_1 == null) {
                if (hashAgg_sorter_0 == null) {
                    hashAgg_sorter_0 = hashAgg_hashMap_0.destructAndCreateExternalSorter();
                } else {
                    hashAgg_sorter_0.merge(hashAgg_hashMap_0.destructAndCreateExternalSorter());
                }

                // the hash map had be spilled, it should have enough memory now,
                // try to allocate buffer again.
                hashAgg_unsafeRowAggBuffer_1 = hashAgg_hashMap_0.getAggregationBufferFromUnsafeRow(
                        (hashAgg_mutableStateArray_0[3].getRow()), hashAgg_unsafeRowKeyHash_1);
                if (hashAgg_unsafeRowAggBuffer_1 == null) {
                    // failed to allocate the first page
                    throw new org.apache.spark.memory.SparkOutOfMemoryError("No enough memory for aggregation");
                }
            }

        }

        // Updates the proper row buffer
        if (hashAgg_fastAggBuffer_1 != null) {
            hashAgg_unsafeRowAggBuffer_1 = hashAgg_fastAggBuffer_1;
        }

        // common sub-expressions

        // evaluate aggregate functions and update aggregation buffers

        hashAgg_hashAgg_isNull_24_0 = true;
        long hashAgg_value_27 = -1L;

        boolean hashAgg_isNull_25 = hashAgg_unsafeRowAggBuffer_1.isNullAt(0);
        long hashAgg_value_28 = hashAgg_isNull_25 ?
                -1L : (hashAgg_unsafeRowAggBuffer_1.getLong(0));

        if (!hashAgg_isNull_25 && (hashAgg_hashAgg_isNull_24_0 ||
                hashAgg_value_28 > hashAgg_value_27)) {
            hashAgg_hashAgg_isNull_24_0 = false;
            hashAgg_value_27 = hashAgg_value_28;
        }

        if (!hashAgg_exprIsNull_2_1 && (hashAgg_hashAgg_isNull_24_0 ||
                hashAgg_expr_2_1 > hashAgg_value_27)) {
            hashAgg_hashAgg_isNull_24_0 = false;
            hashAgg_value_27 = hashAgg_expr_2_1;
        }

        if (!hashAgg_hashAgg_isNull_24_0) {
            hashAgg_unsafeRowAggBuffer_1.setLong(0, hashAgg_value_27);
        } else {
            hashAgg_unsafeRowAggBuffer_1.setNullAt(0);
        }

        long hashAgg_value_31 = hashAgg_unsafeRowAggBuffer_1.getLong(1);

        long hashAgg_value_30 = -1L;

        hashAgg_value_30 = hashAgg_value_31 + 1L;

        hashAgg_unsafeRowAggBuffer_1.setLong(1, hashAgg_value_30);

    }

    private void hashAgg_doAggregateWithKeys_0() throws java.io.IOException {
        if (!hashAgg_initAgg_1) {
            hashAgg_initAgg_1 = true;
            hashAgg_fastHashMap_1 = new hashAgg_FastHashMap_1(((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[7] /* plan */).getTaskContext().taskMemoryManager(), ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[7] /* plan */).getEmptyAggregationBuffer());

            ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[7] /* plan */).getTaskContext().addTaskCompletionListener(
                    new org.apache.spark.util.TaskCompletionListener() {
                        @Override
                        public void onTaskCompletion(org.apache.spark.TaskContext context) {
                            hashAgg_fastHashMap_1.close();
                        }
                    });

            hashAgg_hashMap_1 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[7] /* plan */).createHashMap();
            long hashAgg_beforeAgg_0 = System.nanoTime();
            hashAgg_doAggregateWithKeys_1();
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[15] /* aggTime */).add((System.nanoTime() - hashAgg_beforeAgg_0) / 1000000);
        }
        // output the result

        while ( hashAgg_fastHashMapIter_1.next()) {
            UnsafeRow hashAgg_aggKey_0 = (UnsafeRow) hashAgg_fastHashMapIter_1.getKey();
            UnsafeRow hashAgg_aggBuffer_0 = (UnsafeRow) hashAgg_fastHashMapIter_1.getValue();
            hashAgg_doAggregateWithKeysOutput_0(hashAgg_aggKey_0, hashAgg_aggBuffer_0);

            if (shouldStop()) return;
        }
        hashAgg_fastHashMap_1.close();

        while ( hashAgg_mapIter_1.next()) {
            UnsafeRow hashAgg_aggKey_0 = (UnsafeRow) hashAgg_mapIter_1.getKey();
            UnsafeRow hashAgg_aggBuffer_0 = (UnsafeRow) hashAgg_mapIter_1.getValue();
            hashAgg_doAggregateWithKeysOutput_0(hashAgg_aggKey_0, hashAgg_aggBuffer_0);
            if (shouldStop()) return;
        }
        hashAgg_mapIter_1.close();
        if (hashAgg_sorter_1 == null) {
            hashAgg_hashMap_1.free();
        }

        hashAgg_fastHashMapIter_0 = hashAgg_fastHashMap_0.rowIterator();
        hashAgg_mapIter_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).finishAggregate(hashAgg_hashMap_0, hashAgg_sorter_0, ((org.apache.spark.sql.execution.metric.SQLMetric) references[3] /* peakMemory */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[4] /* spillSize */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[5] /* avgHashProbe */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[6] /* numTasksFallBacked */));

    }

    private void hashAgg_doAggregateWithKeysOutput_1(UnsafeRow hashAgg_keyTerm_1, UnsafeRow hashAgg_bufferTerm_1)
            throws java.io.IOException {
        ((org.apache.spark.sql.execution.metric.SQLMetric) references[16] /* numOutputRows */).add(1);

        long hashAgg_value_33 = hashAgg_keyTerm_1.getLong(0);
        boolean hashAgg_isNull_31 = hashAgg_bufferTerm_1.isNullAt(0);
        long hashAgg_value_34 = hashAgg_isNull_31 ?
                -1L : (hashAgg_bufferTerm_1.getLong(0));
        long hashAgg_value_35 = hashAgg_bufferTerm_1.getLong(1);

        hashAgg_mutableStateArray_0[4].reset();

        hashAgg_mutableStateArray_0[4].zeroOutNullBytes();

        hashAgg_mutableStateArray_0[4].write(0, hashAgg_value_33);

        if (hashAgg_isNull_31) {
            hashAgg_mutableStateArray_0[4].setNullAt(1);
        } else {
            hashAgg_mutableStateArray_0[4].write(1, hashAgg_value_34);
        }

        hashAgg_mutableStateArray_0[4].write(2, hashAgg_value_35);
        append((hashAgg_mutableStateArray_0[4].getRow()));

    }

    private void hashAgg_doConsume_0(InternalRow inputadapter_row_0, long hashAgg_expr_0_0, long hashAgg_expr_1_0, long hashAgg_expr_2_0, boolean hashAgg_exprIsNull_2_0) throws java.io.IOException {
        UnsafeRow hashAgg_unsafeRowAggBuffer_0 = null;
        UnsafeRow hashAgg_fastAggBuffer_0 = null;

        if (!false && !false) {
            hashAgg_fastAggBuffer_0 = hashAgg_fastHashMap_1.findOrInsert(
                    hashAgg_expr_0_0, hashAgg_expr_1_0);
        }
        // Cannot find the key in fast hash map, try regular hash map.
        if (hashAgg_fastAggBuffer_0 == null) {
            // generate grouping key
            hashAgg_mutableStateArray_0[0].reset();

            hashAgg_mutableStateArray_0[0].write(0, hashAgg_expr_0_0);

            hashAgg_mutableStateArray_0[0].write(1, hashAgg_expr_1_0);
            int hashAgg_unsafeRowKeyHash_0 = (hashAgg_mutableStateArray_0[0].getRow()).hashCode();
            if (true) {
                // try to get the buffer from hash map
                hashAgg_unsafeRowAggBuffer_0 =
                        hashAgg_hashMap_1.getAggregationBufferFromUnsafeRow((hashAgg_mutableStateArray_0[0].getRow()), hashAgg_unsafeRowKeyHash_0);
            }
            // Can't allocate buffer from the hash map. Spill the map and fallback to sort-based
            // aggregation after processing all input rows.
            if (hashAgg_unsafeRowAggBuffer_0 == null) {
                if (hashAgg_sorter_1 == null) {
                    hashAgg_sorter_1 = hashAgg_hashMap_1.destructAndCreateExternalSorter();
                } else {
                    hashAgg_sorter_1.merge(hashAgg_hashMap_1.destructAndCreateExternalSorter());
                }

                // the hash map had be spilled, it should have enough memory now,
                // try to allocate buffer again.
                hashAgg_unsafeRowAggBuffer_0 = hashAgg_hashMap_1.getAggregationBufferFromUnsafeRow(
                        (hashAgg_mutableStateArray_0[0].getRow()), hashAgg_unsafeRowKeyHash_0);
                if (hashAgg_unsafeRowAggBuffer_0 == null) {
                    // failed to allocate the first page
                    throw new org.apache.spark.memory.SparkOutOfMemoryError("No enough memory for aggregation");
                }
            }

        }

        // Updates the proper row buffer
        if (hashAgg_fastAggBuffer_0 != null) {
            hashAgg_unsafeRowAggBuffer_0 = hashAgg_fastAggBuffer_0;
        }

        // common sub-expressions

        // evaluate aggregate functions and update aggregation buffers

        hashAgg_hashAgg_isNull_7_0 = true;
        long hashAgg_value_10 = -1L;

        boolean hashAgg_isNull_8 = hashAgg_unsafeRowAggBuffer_0.isNullAt(0);
        long hashAgg_value_11 = hashAgg_isNull_8 ?
                -1L : (hashAgg_unsafeRowAggBuffer_0.getLong(0));

        if (!hashAgg_isNull_8 && (hashAgg_hashAgg_isNull_7_0 ||
                hashAgg_value_11 > hashAgg_value_10)) {
            hashAgg_hashAgg_isNull_7_0 = false;
            hashAgg_value_10 = hashAgg_value_11;
        }

        if (!hashAgg_exprIsNull_2_0 && (hashAgg_hashAgg_isNull_7_0 ||
                hashAgg_expr_2_0 > hashAgg_value_10)) {
            hashAgg_hashAgg_isNull_7_0 = false;
            hashAgg_value_10 = hashAgg_expr_2_0;
        }

        if (!hashAgg_hashAgg_isNull_7_0) {
            hashAgg_unsafeRowAggBuffer_0.setLong(0, hashAgg_value_10);
        } else {
            hashAgg_unsafeRowAggBuffer_0.setNullAt(0);
        }

    }

    private void hashAgg_doAggregateWithKeysOutput_0(UnsafeRow hashAgg_keyTerm_0, UnsafeRow hashAgg_bufferTerm_0)
            throws java.io.IOException {
        ((org.apache.spark.sql.execution.metric.SQLMetric) references[14] /* numOutputRows */).add(1);

        long hashAgg_value_13 = hashAgg_keyTerm_0.getLong(0);
        long hashAgg_value_14 = hashAgg_keyTerm_0.getLong(1);
        boolean hashAgg_isNull_12 = hashAgg_bufferTerm_0.isNullAt(0);
        long hashAgg_value_15 = hashAgg_isNull_12 ?
                -1L : (hashAgg_bufferTerm_0.getLong(0));

        hashAgg_doConsume_1(hashAgg_value_13, hashAgg_value_14, hashAgg_value_15, hashAgg_isNull_12);

    }

    private void hashAgg_doAggregateWithKeys_1() throws java.io.IOException {
        while ( inputadapter_input_0.hasNext()) {
            InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();

            long inputadapter_value_0 = inputadapter_row_0.getLong(0);
            long inputadapter_value_1 = inputadapter_row_0.getLong(1);
            boolean inputadapter_isNull_2 = inputadapter_row_0.isNullAt(2);
            long inputadapter_value_2 = inputadapter_isNull_2 ?
                    -1L : (inputadapter_row_0.getLong(2));

            hashAgg_doConsume_0(inputadapter_row_0, inputadapter_value_0, inputadapter_value_1, inputadapter_value_2, inputadapter_isNull_2);
            // shouldStop check is eliminated
        }

        hashAgg_fastHashMapIter_1 = hashAgg_fastHashMap_1.rowIterator();
        hashAgg_mapIter_1 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[7] /* plan */).finishAggregate(hashAgg_hashMap_1, hashAgg_sorter_1, ((org.apache.spark.sql.execution.metric.SQLMetric) references[10] /* peakMemory */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[11] /* spillSize */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[12] /* avgHashProbe */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[13] /* numTasksFallBacked */));

    }

    protected void processNext() throws java.io.IOException {
        if (!hashAgg_initAgg_0) {
            hashAgg_initAgg_0 = true;
            hashAgg_fastHashMap_0 = new hashAgg_FastHashMap_0(((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).getTaskContext().taskMemoryManager(), ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).getEmptyAggregationBuffer());

            ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).getTaskContext().addTaskCompletionListener(
                    new org.apache.spark.util.TaskCompletionListener() {
                        @Override
                        public void onTaskCompletion(org.apache.spark.TaskContext context) {
                            hashAgg_fastHashMap_0.close();
                        }
                    });

            hashAgg_hashMap_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).createHashMap();
            long wholestagecodegen_beforeAgg_0 = System.nanoTime();
            hashAgg_doAggregateWithKeys_0();
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[17] /* aggTime */).add((System.nanoTime() - wholestagecodegen_beforeAgg_0) / 1000000);
        }
        // output the result

        while ( hashAgg_fastHashMapIter_0.next()) {
            UnsafeRow hashAgg_aggKey_1 = (UnsafeRow) hashAgg_fastHashMapIter_0.getKey();
            UnsafeRow hashAgg_aggBuffer_1 = (UnsafeRow) hashAgg_fastHashMapIter_0.getValue();
            hashAgg_doAggregateWithKeysOutput_1(hashAgg_aggKey_1, hashAgg_aggBuffer_1);

            if (shouldStop()) return;
        }
        hashAgg_fastHashMap_0.close();

        while ( hashAgg_mapIter_0.next()) {
            UnsafeRow hashAgg_aggKey_1 = (UnsafeRow) hashAgg_mapIter_0.getKey();
            UnsafeRow hashAgg_aggBuffer_1 = (UnsafeRow) hashAgg_mapIter_0.getValue();
            hashAgg_doAggregateWithKeysOutput_1(hashAgg_aggKey_1, hashAgg_aggBuffer_1);
            if (shouldStop()) return;
        }
        hashAgg_mapIter_0.close();
        if (hashAgg_sorter_0 == null) {
            hashAgg_hashMap_0.free();
        }
    }

}
