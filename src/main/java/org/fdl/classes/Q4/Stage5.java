package org.fdl.classes.Q4;

// codegenStageId=5
final class GeneratedIteratorForCodegenStage5 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private boolean hashAgg_initAgg_0;
    private boolean hashAgg_bufIsNull_0;
    private long hashAgg_bufValue_0;
    private hashAgg_FastHashMap_0 hashAgg_fastHashMap_0;
    private org.apache.spark.unsafe.KVIterator<UnsafeRow, UnsafeRow> hashAgg_fastHashMapIter_0;
    private org.apache.spark.unsafe.KVIterator hashAgg_mapIter_0;
    private org.apache.spark.sql.execution.UnsafeFixedWidthAggregationMap hashAgg_hashMap_0;
    private org.apache.spark.sql.execution.UnsafeKVExternalSorter hashAgg_sorter_0;
    private scala.collection.Iterator inputadapter_input_0;
    private boolean serializefromobject_resultIsNull_0;
    private boolean serializefromobject_resultIsNull_1;
    private boolean serializefromobject_resultIsNull_2;
    private boolean serializefromobject_resultIsNull_3;
    private boolean serializefromobject_resultIsNull_4;
    private boolean serializefromobject_resultIsNull_5;
    private boolean serializefromobject_resultIsNull_6;
    private boolean serializefromobject_resultIsNull_7;
    private boolean hashAgg_hashAgg_isNull_7_0;
    private java.lang.String[] mapelements_mutableStateArray_0 = new java.lang.String[9];
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] deserializetoobject_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[12];
    private java.lang.String[][] mapelements_mutableStateArray_1 = new java.lang.String[1][];

    public GeneratedIteratorForCodegenStage5(Object[] references) {
        this.references = references;
    }

    public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;
        wholestagecodegen_init_0_0();
        wholestagecodegen_init_0_1();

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
                    2, 0);

            buckets = new int[numBuckets];
            java.util.Arrays.fill(buckets, -1);
        }

        public org.apache.spark.sql.catalyst.expressions.UnsafeRow findOrInsert(long hashAgg_key_0, long hashAgg_key_1) {
            long h = hash(hashAgg_key_0, hashAgg_key_1);
            int step = 0;
            int idx = (int) h & (numBuckets - 1);
            while (step < maxSteps) {
                // Return bucket index if it's either an empty slot or already contains the key
                if (buckets[idx] == -1) {
                    if (numRows < capacity && !isBatchFull) {
                        agg_rowWriter.reset();

                        agg_rowWriter.write(0, hashAgg_key_0);
                        agg_rowWriter.write(1, hashAgg_key_1);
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
                } else if (equals(idx, hashAgg_key_0, hashAgg_key_1)) {
                    return batch.getValueRow(buckets[idx]);
                }
                idx = (idx + 1) & (numBuckets - 1);
                step++;
            }
            // Didn't find it
            return null;
        }

        private boolean equals(int idx, long hashAgg_key_0, long hashAgg_key_1) {
            UnsafeRow row = batch.getKeyRow(buckets[idx]);
            return (row.getLong(0) == hashAgg_key_0) && (row.getLong(1) == hashAgg_key_1);
        }

        private long hash(long hashAgg_key_0, long hashAgg_key_1) {
            long hashAgg_hash_0 = 0;

            long hashAgg_result_0 = hashAgg_key_0;
            hashAgg_hash_0 = (hashAgg_hash_0 ^ (0x9e3779b9)) + hashAgg_result_0 + (hashAgg_hash_0 << 6) + (hashAgg_hash_0 >>> 2);

            long hashAgg_result_1 = hashAgg_key_1;
            hashAgg_hash_0 = (hashAgg_hash_0 ^ (0x9e3779b9)) + hashAgg_result_1 + (hashAgg_hash_0 << 6) + (hashAgg_hash_0 >>> 2);

            return hashAgg_hash_0;
        }

        public org.apache.spark.unsafe.KVIterator<UnsafeRow, UnsafeRow> rowIterator() {
            return batch.rowIterator();
        }

        public void close() {
            batch.close();
        }

    }

    private void mapelements_doConsume_0(java.lang.String mapelements_expr_0_0, boolean mapelements_exprIsNull_0_0) throws java.io.IOException {
        boolean mapelements_isNull_1 = true;
        java.lang.String[] mapelements_value_1 = null;
        mapelements_mutableStateArray_0[0] = mapelements_expr_0_0;

        mapelements_isNull_1 = false;
        if (!mapelements_isNull_1) {
            Object mapelements_funcResult_0 = null;
            mapelements_funcResult_0 = ((scala.Function1) references[7] /* literal */).apply(mapelements_mutableStateArray_0[0]);

            if (mapelements_funcResult_0 != null) {
                mapelements_value_1 = (java.lang.String[]) mapelements_funcResult_0;
            } else {
                mapelements_isNull_1 = true;
            }

        }

        mapelements_doConsume_1(mapelements_value_1, mapelements_isNull_1);

    }

    private void hashAgg_doAggregateWithKeys_0() throws java.io.IOException {
        while ( inputadapter_input_0.hasNext()) {
            InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();

            boolean inputadapter_isNull_0 = inputadapter_row_0.isNullAt(0);
            UTF8String inputadapter_value_0 = inputadapter_isNull_0 ?
                    null : (inputadapter_row_0.getUTF8String(0));

            deserializetoobject_doConsume_0(inputadapter_row_0, inputadapter_value_0, inputadapter_isNull_0);
            // shouldStop check is eliminated
        }

        hashAgg_fastHashMapIter_0 = hashAgg_fastHashMap_0.rowIterator();
        hashAgg_mapIter_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).finishAggregate(hashAgg_hashMap_0, hashAgg_sorter_0, ((org.apache.spark.sql.execution.metric.SQLMetric) references[3] /* peakMemory */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[4] /* spillSize */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[5] /* avgHashProbe */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[6] /* numTasksFallBacked */));

    }

    private void hashAgg_doConsume_0(long hashAgg_expr_0_0, long hashAgg_expr_1_0) throws java.io.IOException {
        UnsafeRow hashAgg_unsafeRowAggBuffer_0 = null;
        UnsafeRow hashAgg_fastAggBuffer_0 = null;

        if (!false && !false) {
            hashAgg_fastAggBuffer_0 = hashAgg_fastHashMap_0.findOrInsert(
                    hashAgg_expr_1_0, hashAgg_expr_0_0);
        }
        // Cannot find the key in fast hash map, try regular hash map.
        if (hashAgg_fastAggBuffer_0 == null) {
            // generate grouping key
            deserializetoobject_mutableStateArray_0[10].reset();

            deserializetoobject_mutableStateArray_0[10].write(0, hashAgg_expr_1_0);

            deserializetoobject_mutableStateArray_0[10].write(1, hashAgg_expr_0_0);
            int hashAgg_unsafeRowKeyHash_0 = (deserializetoobject_mutableStateArray_0[10].getRow()).hashCode();
            if (true) {
                // try to get the buffer from hash map
                hashAgg_unsafeRowAggBuffer_0 =
                        hashAgg_hashMap_0.getAggregationBufferFromUnsafeRow((deserializetoobject_mutableStateArray_0[10].getRow()), hashAgg_unsafeRowKeyHash_0);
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
                        (deserializetoobject_mutableStateArray_0[10].getRow()), hashAgg_unsafeRowKeyHash_0);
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
        long hashAgg_value_8 = -1L;

        boolean hashAgg_isNull_8 = hashAgg_unsafeRowAggBuffer_0.isNullAt(0);
        long hashAgg_value_9 = hashAgg_isNull_8 ?
                -1L : (hashAgg_unsafeRowAggBuffer_0.getLong(0));

        if (!hashAgg_isNull_8 && (hashAgg_hashAgg_isNull_7_0 ||
                hashAgg_value_9 > hashAgg_value_8)) {
            hashAgg_hashAgg_isNull_7_0 = false;
            hashAgg_value_8 = hashAgg_value_9;
        }

        if (!false && (hashAgg_hashAgg_isNull_7_0 ||
                hashAgg_expr_0_0 > hashAgg_value_8)) {
            hashAgg_hashAgg_isNull_7_0 = false;
            hashAgg_value_8 = hashAgg_expr_0_0;
        }

        hashAgg_unsafeRowAggBuffer_0.setLong(0, hashAgg_value_8);

    }

    private void wholestagecodegen_init_0_1() {
        deserializetoobject_mutableStateArray_0[9] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);
        deserializetoobject_mutableStateArray_0[10] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);
        deserializetoobject_mutableStateArray_0[11] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 0);

    }

    private void deserializetoobject_doConsume_0(InternalRow inputadapter_row_0, UTF8String deserializetoobject_expr_0_0, boolean deserializetoobject_exprIsNull_0_0) throws java.io.IOException {
        boolean deserializetoobject_isNull_0 = true;
        java.lang.String deserializetoobject_value_0 = null;
        if (!deserializetoobject_exprIsNull_0_0) {
            deserializetoobject_isNull_0 = false;
            if (!deserializetoobject_isNull_0) {
                Object deserializetoobject_funcResult_0 = null;
                deserializetoobject_funcResult_0 = deserializetoobject_expr_0_0.toString();
                deserializetoobject_value_0 = (java.lang.String) deserializetoobject_funcResult_0;

            }
        }

        mapelements_doConsume_0(deserializetoobject_value_0, deserializetoobject_isNull_0);

    }

    private void mapelements_doConsume_1(java.lang.String[] mapelements_expr_0_1, boolean mapelements_exprIsNull_0_1) throws java.io.IOException {
        boolean mapelements_isNull_6 = true;
        main.scala.Lineitem mapelements_value_6 = null;
        mapelements_mutableStateArray_1[0] = mapelements_expr_0_1;

        mapelements_isNull_6 = false;
        if (!mapelements_isNull_6) {
            Object mapelements_funcResult_1 = null;
            mapelements_funcResult_1 = ((scala.Function1) references[8] /* literal */).apply(mapelements_mutableStateArray_1[0]);

            if (mapelements_funcResult_1 != null) {
                mapelements_value_6 = (main.scala.Lineitem) mapelements_funcResult_1;
            } else {
                mapelements_isNull_6 = true;
            }

        }

        serializefromobject_doConsume_0(mapelements_value_6, mapelements_isNull_6);

    }

    private void serializefromobject_doConsume_0(main.scala.Lineitem serializefromobject_expr_0_0, boolean serializefromobject_exprIsNull_0_0) throws java.io.IOException {
        do {
            serializefromobject_resultIsNull_4 = false;

            if (!serializefromobject_resultIsNull_4) {
                if (serializefromobject_exprIsNull_0_0) {
                    throw new NullPointerException(((java.lang.String) references[21] /* errMsg */));
                }
                boolean serializefromobject_isNull_54 = true;
                java.lang.String serializefromobject_value_54 = null;
                serializefromobject_isNull_54 = false;
                if (!serializefromobject_isNull_54) {
                    Object serializefromobject_funcResult_4 = null;
                    serializefromobject_funcResult_4 = serializefromobject_expr_0_0.l_receiptdate();

                    if (serializefromobject_funcResult_4 != null) {
                        serializefromobject_value_54 = (java.lang.String) serializefromobject_funcResult_4;
                    } else {
                        serializefromobject_isNull_54 = true;
                    }

                }
                serializefromobject_resultIsNull_4 = serializefromobject_isNull_54;
                mapelements_mutableStateArray_0[5] = serializefromobject_value_54;
            }

            boolean serializefromobject_isNull_53 = serializefromobject_resultIsNull_4;
            UTF8String serializefromobject_value_53 = null;
            if (!serializefromobject_resultIsNull_4) {
                serializefromobject_value_53 = org.apache.spark.unsafe.types.UTF8String.fromString(mapelements_mutableStateArray_0[5]);
            }

            boolean filter_value_2 = !serializefromobject_isNull_53;
            if (!filter_value_2) continue;

            serializefromobject_resultIsNull_3 = false;

            if (!serializefromobject_resultIsNull_3) {
                if (serializefromobject_exprIsNull_0_0) {
                    throw new NullPointerException(((java.lang.String) references[20] /* errMsg */));
                }
                boolean serializefromobject_isNull_49 = true;
                java.lang.String serializefromobject_value_49 = null;
                serializefromobject_isNull_49 = false;
                if (!serializefromobject_isNull_49) {
                    Object serializefromobject_funcResult_3 = null;
                    serializefromobject_funcResult_3 = serializefromobject_expr_0_0.l_commitdate();

                    if (serializefromobject_funcResult_3 != null) {
                        serializefromobject_value_49 = (java.lang.String) serializefromobject_funcResult_3;
                    } else {
                        serializefromobject_isNull_49 = true;
                    }

                }
                serializefromobject_resultIsNull_3 = serializefromobject_isNull_49;
                mapelements_mutableStateArray_0[4] = serializefromobject_value_49;
            }

            boolean serializefromobject_isNull_48 = serializefromobject_resultIsNull_3;
            UTF8String serializefromobject_value_48 = null;
            if (!serializefromobject_resultIsNull_3) {
                serializefromobject_value_48 = org.apache.spark.unsafe.types.UTF8String.fromString(mapelements_mutableStateArray_0[4]);
            }

            boolean filter_value_5 = !serializefromobject_isNull_48;
            if (!filter_value_5) continue;

            boolean filter_value_6 = false;
            filter_value_6 = serializefromobject_value_53.compare(serializefromobject_value_48) > 0;
            if (!filter_value_6) continue;

            ((org.apache.spark.sql.execution.metric.SQLMetric) references[25] /* numOutputRows */).add(1);

            // common sub-expressions

            if (serializefromobject_exprIsNull_0_0) {
                throw new NullPointerException(((java.lang.String) references[11] /* errMsg */));
            }
            boolean serializefromobject_isNull_9 = true;
            long serializefromobject_value_9 = -1L;
            serializefromobject_isNull_9 = false;
            if (!serializefromobject_isNull_9) {
                serializefromobject_value_9 = serializefromobject_expr_0_0.l_suppkey();
            }
            if (serializefromobject_exprIsNull_0_0) {
                throw new NullPointerException(((java.lang.String) references[9] /* errMsg */));
            }
            boolean serializefromobject_isNull_1 = true;
            long serializefromobject_value_1 = -1L;
            serializefromobject_isNull_1 = false;
            if (!serializefromobject_isNull_1) {
                serializefromobject_value_1 = serializefromobject_expr_0_0.l_orderkey();
            }

            hashAgg_doConsume_0(serializefromobject_value_9, serializefromobject_value_1);

        } while(false);

    }

    private void hashAgg_doAggregateWithKeysOutput_0(UnsafeRow hashAgg_keyTerm_0, UnsafeRow hashAgg_bufferTerm_0)
            throws java.io.IOException {
        ((org.apache.spark.sql.execution.metric.SQLMetric) references[26] /* numOutputRows */).add(1);

        long hashAgg_value_11 = hashAgg_keyTerm_0.getLong(0);
        long hashAgg_value_12 = hashAgg_keyTerm_0.getLong(1);
        boolean hashAgg_isNull_12 = hashAgg_bufferTerm_0.isNullAt(0);
        long hashAgg_value_13 = hashAgg_isNull_12 ?
                -1L : (hashAgg_bufferTerm_0.getLong(0));

        deserializetoobject_mutableStateArray_0[11].reset();

        deserializetoobject_mutableStateArray_0[11].zeroOutNullBytes();

        deserializetoobject_mutableStateArray_0[11].write(0, hashAgg_value_11);

        deserializetoobject_mutableStateArray_0[11].write(1, hashAgg_value_12);

        if (hashAgg_isNull_12) {
            deserializetoobject_mutableStateArray_0[11].setNullAt(2);
        } else {
            deserializetoobject_mutableStateArray_0[11].write(2, hashAgg_value_13);
        }
        append((deserializetoobject_mutableStateArray_0[11].getRow()));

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
            ((org.apache.spark.sql.execution.metric.SQLMetric) references[27] /* aggTime */).add((System.nanoTime() - wholestagecodegen_beforeAgg_0) / 1000000);
        }
        // output the result

        while ( hashAgg_fastHashMapIter_0.next()) {
            UnsafeRow hashAgg_aggKey_0 = (UnsafeRow) hashAgg_fastHashMapIter_0.getKey();
            UnsafeRow hashAgg_aggBuffer_0 = (UnsafeRow) hashAgg_fastHashMapIter_0.getValue();
            hashAgg_doAggregateWithKeysOutput_0(hashAgg_aggKey_0, hashAgg_aggBuffer_0);

            if (shouldStop()) return;
        }
        hashAgg_fastHashMap_0.close();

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

    private void wholestagecodegen_init_0_0() {
        inputadapter_input_0 = inputs[0];
        deserializetoobject_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[2] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[3] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[4] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[5] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[6] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(16, 256);
        deserializetoobject_mutableStateArray_0[7] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(16, 256);
        deserializetoobject_mutableStateArray_0[8] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);

    }
}

