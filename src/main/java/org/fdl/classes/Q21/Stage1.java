package org.fdl.classes;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.unsafe.types.UTF8String;

// codegenStageId=1
/* 006 */ final class GeneratedIteratorForCodegenStage1 extends org.apache.spark.sql.execution.BufferedRowIterator {
/* 007 */   private Object[] references;
/* 008 */   private scala.collection.Iterator[] inputs;
/* 009 */   private scala.collection.Iterator inputadapter_input_0;
/* 010 */   private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] filter_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[1];
/* 011 */
/* 012 */   public GeneratedIteratorForCodegenStage1(Object[] references) {
/* 013 */     this.references = references;
/* 014 */   }
/* 015 */
/* 016 */   public void init(int index, scala.collection.Iterator[] inputs) {
/* 017 */     partitionIndex = index;
/* 018 */     this.inputs = inputs;
/* 019 */     inputadapter_input_0 = inputs[0];
/* 020 */     filter_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 32);
/* 021 */
/* 022 */   }
/* 023 */
/* 024 */   protected void processNext() throws java.io.IOException {
/* 025 */     while ( inputadapter_input_0.hasNext()) {
/* 026 */       InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();
/* 027 */
/* 028 */       do {
/* 029 */         boolean inputadapter_isNull_0 = inputadapter_row_0.isNullAt(0);
/* 030 */         int inputadapter_value_0 = inputadapter_isNull_0 ?
/* 031 */         -1 : (inputadapter_row_0.getInt(0));
/* 032 */
/* 033 */         boolean filter_value_2 = !inputadapter_isNull_0;
/* 034 */         if (!filter_value_2) continue;
/* 035 */
/* 036 */         boolean inputadapter_isNull_2 = inputadapter_row_0.isNullAt(2);
/* 037 */         int inputadapter_value_2 = inputadapter_isNull_2 ?
/* 038 */         -1 : (inputadapter_row_0.getInt(2));
/* 039 */
/* 040 */         boolean filter_value_5 = !inputadapter_isNull_2;
/* 041 */         if (!filter_value_5) continue;
/* 042 */
/* 043 */         ((org.apache.spark.sql.execution.metric.SQLMetric) references[0] /* numOutputRows */).add(1);
/* 044 */
/* 045 */         boolean inputadapter_isNull_1 = inputadapter_row_0.isNullAt(1);
/* 046 */         UTF8String inputadapter_value_1 = inputadapter_isNull_1 ?
/* 047 */         null : (inputadapter_row_0.getUTF8String(1));
/* 048 */         filter_mutableStateArray_0[0].reset();
/* 049 */
/* 050 */         filter_mutableStateArray_0[0].zeroOutNullBytes();
/* 051 */
/* 052 */         filter_mutableStateArray_0[0].write(0, inputadapter_value_0);
/* 053 */
/* 054 */         if (inputadapter_isNull_1) {
/* 055 */           filter_mutableStateArray_0[0].setNullAt(1);
/* 056 */         } else {
/* 057 */           filter_mutableStateArray_0[0].write(1, inputadapter_value_1);
/* 058 */         }
/* 059 */
/* 060 */         filter_mutableStateArray_0[0].write(2, inputadapter_value_2);
/* 061 */         append((filter_mutableStateArray_0[0].getRow()));
/* 062 */
/* 063 */       } while(false);
/* 064 */       if (shouldStop()) return;
/* 065 */     }
/* 066 */   }
/* 067 */
/* 068 */ }