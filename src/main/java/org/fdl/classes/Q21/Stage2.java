package org.fdl.classes;

import org.apache.spark.sql.catalyst.InternalRow;

// codegenStageId=2
/* 006 */ final class GeneratedIteratorForCodegenStage2 extends org.apache.spark.sql.execution.BufferedRowIterator {
/* 007 */   private Object[] references;
/* 008 */   private scala.collection.Iterator[] inputs;
/* 009 */   private scala.collection.Iterator inputadapter_input_0;
/* 010 */   private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] filter_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[2];
/* 011 */
/* 012 */   public GeneratedIteratorForCodegenStage2(Object[] references) {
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
/* 048 */         boolean inputadapter_isNull_1 = inputadapter_row_0.isNullAt(1);
/* 049 */         int inputadapter_value_1 = inputadapter_isNull_1 ?
/* 050 */         -1 : (inputadapter_row_0.getInt(1));
/* 051 */
/* 052 */         boolean filter_value_11 = !inputadapter_isNull_1;
/* 053 */         if (!filter_value_11) continue;
/* 054 */
/* 055 */         boolean inputadapter_isNull_0 = inputadapter_row_0.isNullAt(0);
/* 056 */         int inputadapter_value_0 = inputadapter_isNull_0 ?
/* 057 */         -1 : (inputadapter_row_0.getInt(0));
/* 058 */
/* 059 */         boolean filter_value_14 = !inputadapter_isNull_0;
/* 060 */         if (!filter_value_14) continue;
/* 061 */
///* 062 */         ((org.apache.spark.sql.execution.metric.SQLMetric) references[0] /* numOutputRows */).add(1);
/* 063 */
/* 064 */         // common sub-expressions
/* 065 */
/* 066 */         filter_mutableStateArray_0[1].reset();
/* 067 */
/* 068 */         if (false) {
/* 069 */           filter_mutableStateArray_0[1].setNullAt(0);
/* 070 */         } else {
/* 071 */           filter_mutableStateArray_0[1].write(0, inputadapter_value_0);
/* 072 */         }
/* 073 */
/* 074 */         if (false) {
/* 075 */           filter_mutableStateArray_0[1].setNullAt(1);
/* 076 */         } else {
/* 077 */           filter_mutableStateArray_0[1].write(1, inputadapter_value_1);
/* 078 */         }
/* 079 */         append((filter_mutableStateArray_0[1].getRow()));
/* 080 */
/* 081 */       } while(false);
/* 082 */       if (shouldStop()) return;
/* 083 */     }
/* 084 */   }
/* 085 */
/* 086 */ }