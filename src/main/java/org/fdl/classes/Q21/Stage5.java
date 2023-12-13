package org.fdl.classes;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.unsafe.types.UTF8String;

// codegenStageId=5
/* 006 */ final class GeneratedIteratorForCodegenStage5 extends org.apache.spark.sql.execution.BufferedRowIterator {
/* 007 */   private Object[] references;
/* 008 */   private scala.collection.Iterator[] inputs;
/* 009 */   private scala.collection.Iterator inputadapter_input_0;
/* 010 */   private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] filter_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[2];
/* 011 */
/* 012 */   public GeneratedIteratorForCodegenStage5(Object[] references) {
/* 013 */     this.references = references;
/* 014 */   }
/* 015 */
/* 016 */   public void init(int index, scala.collection.Iterator[] inputs) {
/* 017 */     partitionIndex = index;
/* 018 */     this.inputs = inputs;
/* 019 */     inputadapter_input_0 = inputs[0];
/* 020 */     filter_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 32);
/* 021 */     filter_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 0);
/* 022 */
/* 023 */   }
/* 024 */
/* 025 */   protected void processNext() throws java.io.IOException {
/* 026 */     while ( inputadapter_input_0.hasNext()) {
/* 027 */       InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();
/* 028 */
/* 029 */       do {
/* 030 */         boolean inputadapter_isNull_1 = inputadapter_row_0.isNullAt(1);
/* 031 */         UTF8String inputadapter_value_1 = inputadapter_isNull_1 ?
/* 032 */         null : (inputadapter_row_0.getUTF8String(1));
/* 033 */
/* 034 */         boolean filter_value_2 = !inputadapter_isNull_1;
/* 035 */         if (!filter_value_2) continue;
/* 036 */
/* 037 */         boolean filter_value_3 = false;
/* 038 */         filter_value_3 = inputadapter_value_1.equals(((UTF8String) references[1] /* literal */));
/* 039 */         if (!filter_value_3) continue;
/* 040 */
/* 041 */         boolean inputadapter_isNull_0 = inputadapter_row_0.isNullAt(0);
/* 042 */         int inputadapter_value_0 = inputadapter_isNull_0 ?
/* 043 */         -1 : (inputadapter_row_0.getInt(0));
/* 044 */
/* 045 */         boolean filter_value_8 = !inputadapter_isNull_0;
/* 046 */         if (!filter_value_8) continue;
/* 047 */
///* 048 */         ((org.apache.spark.sql.execution.metric.SQLMetric) references[0] /* numOutputRows */).add(1);
/* 049 */
/* 050 */         // common sub-expressions
/* 051 */
/* 052 */         filter_mutableStateArray_0[1].reset();
/* 053 */
/* 054 */         if (false) {
/* 055 */           filter_mutableStateArray_0[1].setNullAt(0);
/* 056 */         } else {
/* 057 */           filter_mutableStateArray_0[1].write(0, inputadapter_value_0);
/* 058 */         }
/* 059 */         append((filter_mutableStateArray_0[1].getRow()));
/* 060 */
/* 061 */       } while(false);
/* 062 */       if (shouldStop()) return;
/* 063 */     }
/* 064 */   }
/* 065 */
/* 066 */ }