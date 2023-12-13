package org.fdl.classes;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.unsafe.types.UTF8String;

// codegenStageId=13
/* 006 */ final class GeneratedIteratorForCodegenStage13 extends org.apache.spark.sql.execution.BufferedRowIterator {
/* 007 */   private Object[] references;
/* 008 */   private scala.collection.Iterator[] inputs;
/* 009 */   private boolean hashAgg_initAgg_0;
/* 010 */   private org.apache.spark.unsafe.KVIterator hashAgg_mapIter_0;
/* 011 */   private org.apache.spark.sql.execution.UnsafeFixedWidthAggregationMap hashAgg_hashMap_0;
/* 012 */   private org.apache.spark.sql.execution.UnsafeKVExternalSorter hashAgg_sorter_0;
/* 013 */   private scala.collection.Iterator inputadapter_input_0;
/* 014 */   private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] hashAgg_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[2];
/* 015 */
/* 016 */   public GeneratedIteratorForCodegenStage13(Object[] references) {
/* 017 */     this.references = references;
/* 018 */   }
/* 019 */
/* 020 */   public void init(int index, scala.collection.Iterator[] inputs) {
/* 021 */     partitionIndex = index;
/* 022 */     this.inputs = inputs;
/* 023 */
/* 024 */     inputadapter_input_0 = inputs[0];
/* 025 */     hashAgg_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
/* 026 */     hashAgg_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 32);
/* 027 */
/* 028 */   }
/* 029 */
/* 030 */   private void hashAgg_doAggregateWithKeys_0() throws java.io.IOException {
/* 031 */     while ( inputadapter_input_0.hasNext()) {
/* 032 */       InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();
/* 033 */
/* 034 */       boolean inputadapter_isNull_0 = inputadapter_row_0.isNullAt(0);
/* 035 */       UTF8String inputadapter_value_0 = inputadapter_isNull_0 ?
/* 036 */       null : (inputadapter_row_0.getUTF8String(0));
/* 037 */       long inputadapter_value_1 = inputadapter_row_0.getLong(1);
/* 038 */
/* 039 */       hashAgg_doConsume_0(inputadapter_row_0, inputadapter_value_0, inputadapter_isNull_0, inputadapter_value_1);
/* 040 */       // shouldStop check is eliminated
/* 041 */     }
/* 042 */
/* 043 */     hashAgg_mapIter_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).finishAggregate(hashAgg_hashMap_0, hashAgg_sorter_0, ((org.apache.spark.sql.execution.metric.SQLMetric) references[1] /* peakMemory */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[2] /* spillSize */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[3] /* avgHashProbe */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[4] /* numTasksFallBacked */));
/* 044 */   }
/* 045 */
/* 046 */   private void hashAgg_doConsume_0(InternalRow inputadapter_row_0, UTF8String hashAgg_expr_0_0, boolean hashAgg_exprIsNull_0_0, long hashAgg_expr_1_0) throws java.io.IOException {
/* 047 */     UnsafeRow hashAgg_unsafeRowAggBuffer_0 = null;
/* 048 */
/* 049 */     // generate grouping key
/* 050 */     hashAgg_mutableStateArray_0[0].reset();
/* 051 */
/* 052 */     hashAgg_mutableStateArray_0[0].zeroOutNullBytes();
/* 053 */
/* 054 */     if (hashAgg_exprIsNull_0_0) {
/* 055 */       hashAgg_mutableStateArray_0[0].setNullAt(0);
/* 056 */     } else {
/* 057 */       hashAgg_mutableStateArray_0[0].write(0, hashAgg_expr_0_0);
/* 058 */     }
/* 059 */     int hashAgg_unsafeRowKeyHash_0 = (hashAgg_mutableStateArray_0[0].getRow()).hashCode();
/* 060 */     if (true) {
/* 061 */       // try to get the buffer from hash map
/* 062 */       hashAgg_unsafeRowAggBuffer_0 =
/* 063 */       hashAgg_hashMap_0.getAggregationBufferFromUnsafeRow((hashAgg_mutableStateArray_0[0].getRow()), hashAgg_unsafeRowKeyHash_0);
/* 064 */     }
/* 065 */     // Can't allocate buffer from the hash map. Spill the map and fallback to sort-based
/* 066 */     // aggregation after processing all input rows.
/* 067 */     if (hashAgg_unsafeRowAggBuffer_0 == null) {
/* 068 */       if (hashAgg_sorter_0 == null) {
/* 069 */         hashAgg_sorter_0 = hashAgg_hashMap_0.destructAndCreateExternalSorter();
/* 070 */       } else {
/* 071 */         hashAgg_sorter_0.merge(hashAgg_hashMap_0.destructAndCreateExternalSorter());
/* 072 */       }
/* 073 */
/* 074 */       // the hash map had be spilled, it should have enough memory now,
/* 075 */       // try to allocate buffer again.
/* 076 */       hashAgg_unsafeRowAggBuffer_0 = hashAgg_hashMap_0.getAggregationBufferFromUnsafeRow(
/* 077 */         (hashAgg_mutableStateArray_0[0].getRow()), hashAgg_unsafeRowKeyHash_0);
/* 078 */       if (hashAgg_unsafeRowAggBuffer_0 == null) {
/* 079 */         // failed to allocate the first page
/* 080 */         throw new org.apache.spark.memory.SparkOutOfMemoryError("No enough memory for aggregation");
/* 081 */       }
/* 082 */     }
/* 083 */
/* 084 */     // common sub-expressions
/* 085 */
/* 086 */     // evaluate aggregate functions and update aggregation buffers
/* 087 */
/* 088 */     long hashAgg_value_3 = hashAgg_unsafeRowAggBuffer_0.getLong(0);
/* 089 */
/* 090 */     long hashAgg_value_2 = -1L;
/* 091 */
/* 092 */     hashAgg_value_2 = hashAgg_value_3 + hashAgg_expr_1_0;
/* 093 */
/* 094 */     hashAgg_unsafeRowAggBuffer_0.setLong(0, hashAgg_value_2);
/* 095 */
/* 096 */   }
/* 097 */
/* 098 */   private void hashAgg_doAggregateWithKeysOutput_0(UnsafeRow hashAgg_keyTerm_0, UnsafeRow hashAgg_bufferTerm_0)
/* 099 */   throws java.io.IOException {
///* 100 */     ((org.apache.spark.sql.execution.metric.SQLMetric) references[5] /* numOutputRows */).add(1);
/* 101 */
/* 102 */     boolean hashAgg_isNull_5 = hashAgg_keyTerm_0.isNullAt(0);
/* 103 */     UTF8String hashAgg_value_5 = hashAgg_isNull_5 ?
/* 104 */     null : (hashAgg_keyTerm_0.getUTF8String(0));
/* 105 */     long hashAgg_value_6 = hashAgg_bufferTerm_0.getLong(0);
/* 106 */
/* 107 */     hashAgg_mutableStateArray_0[1].reset();
/* 108 */
/* 109 */     hashAgg_mutableStateArray_0[1].zeroOutNullBytes();
/* 110 */
/* 111 */     if (hashAgg_isNull_5) {
/* 112 */       hashAgg_mutableStateArray_0[1].setNullAt(0);
/* 113 */     } else {
/* 114 */       hashAgg_mutableStateArray_0[1].write(0, hashAgg_value_5);
/* 115 */     }
/* 116 */
/* 117 */     hashAgg_mutableStateArray_0[1].write(1, hashAgg_value_6);
/* 118 */     append((hashAgg_mutableStateArray_0[1].getRow()));
/* 119 */
/* 120 */   }
/* 121 */
/* 122 */   protected void processNext() throws java.io.IOException {
/* 123 */     if (!hashAgg_initAgg_0) {
/* 124 */       hashAgg_initAgg_0 = true;
/* 125 */
/* 126 */       hashAgg_hashMap_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).createHashMap();
/* 127 */       long wholestagecodegen_beforeAgg_0 = System.nanoTime();
/* 128 */       hashAgg_doAggregateWithKeys_0();
///* 129 */       ((org.apache.spark.sql.execution.metric.SQLMetric) references[6] /* aggTime */).add((System.nanoTime() - wholestagecodegen_beforeAgg_0) / 1000000);
/* 130 */     }
/* 131 */     // output the result
/* 132 */
/* 133 */     while ( hashAgg_mapIter_0.next()) {
/* 134 */       UnsafeRow hashAgg_aggKey_0 = (UnsafeRow) hashAgg_mapIter_0.getKey();
/* 135 */       UnsafeRow hashAgg_aggBuffer_0 = (UnsafeRow) hashAgg_mapIter_0.getValue();
/* 136 */       hashAgg_doAggregateWithKeysOutput_0(hashAgg_aggKey_0, hashAgg_aggBuffer_0);
/* 137 */       if (shouldStop()) return;
/* 138 */     }
/* 139 */     hashAgg_mapIter_0.close();
/* 140 */     if (hashAgg_sorter_0 == null) {
/* 141 */       hashAgg_hashMap_0.free();
/* 142 */     }
/* 143 */   }
/* 144 */
/* 145 */ }

