package org.fdl.classes;

import org.apache.spark.sql.catalyst.InternalRow;

// codegenStageId=3
/* 006 */ final class GeneratedIteratorForCodegenStage3 extends org.apache.spark.sql.execution.BufferedRowIterator {
/* 007 */   private Object[] references;
/* 008 */   private scala.collection.Iterator[] inputs;
/* 009 */   private scala.collection.Iterator inputadapter_input_0;
/* 010 */   private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] filter_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[2];
/* 011 */
/* 012 */   public GeneratedIteratorForCodegenStage3(Object[] references) {
/* 013 */     this.references = references;
/* 014 */   }
/* 015 */
/* 016 */   public void init(int index, scala.collection.Iterator[] inputs) {
/* 017 */     partitionIndex = index;
/* 018 */     this.inputs = inputs;
/* 019 */     inputadapter_input_0 = inputs[0];
/* 020 */     filter_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(4, 0);
/* 021 */     filter_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);
/* 022 */
/* 023 */   }
/* 024 */
/* 025 */   protected void processNext() throws java.io.IOException {
/* 026 */     while ( inputadapter_input_0.hasNext()) {
/* 027 */       InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();
/* 028 */
/* 029 */       do {
/* 030 */         boolean inputadapter_isNull_3 = inputadapter_row_0.isNullAt(3);
/* 031 */         int inputadapter_value_3 = inputadapter_isNull_3 ?
/* 032 */         -1 : (inputadapter_row_0.getInt(3));
/* 033 */
/* 034 */         boolean filter_value_2 = !inputadapter_isNull_3;
/* 035 */         if (!filter_value_2) continue;
/* 036 */
/* 037 */         boolean inputadapter_isNull_2 = inputadapter_row_0.isNullAt(2);
/* 038 */         int inputadapter_value_2 = inputadapter_isNull_2 ?
/* 039 */         -1 : (inputadapter_row_0.getInt(2));
/* 040 */
/* 041 */         boolean filter_value_5 = !inputadapter_isNull_2;
/* 042 */         if (!filter_value_5) continue;
/* 043 */
/* 044 */         boolean filter_value_6 = false;
/* 045 */         filter_value_6 = inputadapter_value_3 > inputadapter_value_2;
/* 046 */         if (!filter_value_6) continue;
/* 047 */
///* 048 */         ((org.apache.spark.sql.execution.metric.SQLMetric) references[0] /* numOutputRows */).add(1);
/* 049 */
/* 050 */         // common sub-expressions
/* 051 */
/* 052 */         boolean inputadapter_isNull_0 = inputadapter_row_0.isNullAt(0);
/* 053 */         int inputadapter_value_0 = inputadapter_isNull_0 ?
/* 054 */         -1 : (inputadapter_row_0.getInt(0));
/* 055 */         boolean inputadapter_isNull_1 = inputadapter_row_0.isNullAt(1);
/* 056 */         int inputadapter_value_1 = inputadapter_isNull_1 ?
/* 057 */         -1 : (inputadapter_row_0.getInt(1));
/* 058 */         filter_mutableStateArray_0[1].reset();
/* 059 */
/* 060 */         filter_mutableStateArray_0[1].zeroOutNullBytes();
/* 061 */
/* 062 */         if (inputadapter_isNull_0) {
/* 063 */           filter_mutableStateArray_0[1].setNullAt(0);
/* 064 */         } else {
/* 065 */           filter_mutableStateArray_0[1].write(0, inputadapter_value_0);
/* 066 */         }
/* 067 */
/* 068 */         if (inputadapter_isNull_1) {
/* 069 */           filter_mutableStateArray_0[1].setNullAt(1);
/* 070 */         } else {
/* 071 */           filter_mutableStateArray_0[1].write(1, inputadapter_value_1);
/* 072 */         }
/* 073 */         append((filter_mutableStateArray_0[1].getRow()));
/* 074 */
/* 075 */       } while(false);
/* 076 */       if (shouldStop()) return;
/* 077 */     }
/* 078 */   }
/* 079 */
/* 080 */ }