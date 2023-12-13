// codegenStageId=8
/* 006 */ final class GeneratedIteratorForCodegenStage8 extends org.apache.spark.sql.execution.BufferedRowIterator {
/* 007 */   private Object[] references;
/* 008 */   private scala.collection.Iterator[] inputs;
/* 009 */   private scala.collection.Iterator smj_streamedInput_0;
/* 010 */   private scala.collection.Iterator smj_bufferedInput_0;
/* 011 */   private InternalRow smj_streamedRow_0;
/* 012 */   private InternalRow smj_bufferedRow_0;
/* 013 */   private int smj_value_2;
/* 014 */   private org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray smj_matches_0;
/* 015 */   private int smj_value_3;
/* 016 */   private boolean wholestagecodegen_initJoin_0;
/* 017 */   private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] smj_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[1];
/* 018 */
/* 019 */   public GeneratedIteratorForCodegenStage8(Object[] references) {
/* 020 */     this.references = references;
/* 021 */   }
/* 022 */
/* 023 */   public void init(int index, scala.collection.Iterator[] inputs) {
/* 024 */     partitionIndex = index;
/* 025 */     this.inputs = inputs;
/* 026 */     smj_streamedInput_0 = inputs[0];
/* 027 */     smj_bufferedInput_0 = inputs[1];
/* 028 */
/* 029 */     smj_matches_0 = new org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray(2147483632, 2147483647);
/* 030 */     smj_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);
/* 031 */
/* 032 */   }
/* 033 */
/* 034 */   private boolean smj_findNextJoinRows_0(
/* 035 */     scala.collection.Iterator streamedIter,
/* 036 */     scala.collection.Iterator bufferedIter) {
/* 037 */     smj_streamedRow_0 = null;
/* 038 */     int comp = 0;
/* 039 */     while (smj_streamedRow_0 == null) {
/* 040 */       if (!streamedIter.hasNext()) return false;
/* 041 */       smj_streamedRow_0 = (InternalRow) streamedIter.next();
/* 042 */       boolean smj_isNull_0 = smj_streamedRow_0.isNullAt(0);
/* 043 */       int smj_value_0 = smj_isNull_0 ?
/* 044 */       -1 : (smj_streamedRow_0.getInt(0));
/* 045 */       if (smj_isNull_0) {
/* 046 */         smj_streamedRow_0 = null;
/* 047 */         continue;
/* 048 */
/* 049 */       }
/* 050 */       if (!smj_matches_0.isEmpty()) {
/* 051 */         comp = 0;
/* 052 */         if (comp == 0) {
/* 053 */           comp = (smj_value_0 > smj_value_3 ? 1 : smj_value_0 < smj_value_3 ? -1 : 0);
/* 054 */         }
/* 055 */
/* 056 */         if (comp == 0) {
/* 057 */           return true;
/* 058 */         }
/* 059 */         smj_matches_0.clear();
/* 060 */       }
/* 061 */
/* 062 */       do {
/* 063 */         if (smj_bufferedRow_0 == null) {
/* 064 */           if (!bufferedIter.hasNext()) {
/* 065 */             smj_value_3 = smj_value_0;
/* 066 */             return !smj_matches_0.isEmpty();
/* 067 */           }
/* 068 */           smj_bufferedRow_0 = (InternalRow) bufferedIter.next();
/* 069 */           boolean smj_isNull_1 = smj_bufferedRow_0.isNullAt(0);
/* 070 */           int smj_value_1 = smj_isNull_1 ?
/* 071 */           -1 : (smj_bufferedRow_0.getInt(0));
/* 072 */           if (smj_isNull_1) {
/* 073 */             smj_bufferedRow_0 = null;
/* 074 */             continue;
/* 075 */           }
/* 076 */           smj_value_2 = smj_value_1;
/* 077 */         }
/* 078 */
/* 079 */         comp = 0;
/* 080 */         if (comp == 0) {
/* 081 */           comp = (smj_value_0 > smj_value_2 ? 1 : smj_value_0 < smj_value_2 ? -1 : 0);
/* 082 */         }
/* 083 */
/* 084 */         if (comp > 0) {
/* 085 */           smj_bufferedRow_0 = null;
/* 086 */         } else if (comp < 0) {
/* 087 */           if (!smj_matches_0.isEmpty()) {
/* 088 */             smj_value_3 = smj_value_0;
/* 089 */             return true;
/* 090 */           } else {
/* 091 */             smj_streamedRow_0 = null;
/* 092 */           }
/* 093 */         } else {
/* 094 */           smj_matches_0.add((UnsafeRow) smj_bufferedRow_0);
/* 095 */           smj_bufferedRow_0 = null;
/* 096 */         }
/* 097 */       } while (smj_streamedRow_0 != null);
/* 098 */     }
/* 099 */     return false; // unreachable
/* 100 */   }
/* 101 */
/* 102 */   protected void processNext() throws java.io.IOException {
/* 103 */     if (!wholestagecodegen_initJoin_0) {
/* 104 */       wholestagecodegen_initJoin_0 = true;
/* 105 */
/* 106 */       ((org.apache.spark.sql.execution.joins.SortMergeJoinExec) references[1] /* plan */).getTaskContext().addTaskCompletionListener(
/* 107 */         new org.apache.spark.util.TaskCompletionListener() {
/* 108 */           @Override
/* 109 */           public void onTaskCompletion(org.apache.spark.TaskContext context) {
/* 110 */             ((org.apache.spark.sql.execution.metric.SQLMetric) references[2] /* spillSize */).add(smj_matches_0.spillSize());
/* 111 */           }
/* 112 */         });
/* 113 */
/* 114 */     }
/* 115 */
/* 116 */     while (smj_findNextJoinRows_0(smj_streamedInput_0, smj_bufferedInput_0)) {
/* 117 */       boolean smj_isNull_2 = false;
/* 118 */       int smj_value_4 = -1;
/* 119 */
/* 120 */       boolean smj_isNull_3 = false;
/* 121 */       int smj_value_5 = -1;
/* 122 */
/* 123 */       boolean smj_loaded_0 = false;
/* 124 */       smj_isNull_3 = smj_streamedRow_0.isNullAt(1);
/* 125 */       smj_value_5 = smj_isNull_3 ? -1 : (smj_streamedRow_0.getInt(1));
/* 126 */       scala.collection.Iterator<UnsafeRow> smj_iterator_0 = smj_matches_0.generateIterator();
/* 127 */
/* 128 */       boolean wholestagecodegen_hasOutputRow_0 = false;
/* 129 */
/* 130 */       while (!wholestagecodegen_hasOutputRow_0 && smj_iterator_0.hasNext()) {
/* 131 */         InternalRow smj_bufferedRow_1 = (InternalRow) smj_iterator_0.next();
/* 132 */         boolean smj_isNull_5 = smj_bufferedRow_1.isNullAt(1);
/* 133 */         int smj_value_7 = smj_isNull_5 ?
/* 134 */         -1 : (smj_bufferedRow_1.getInt(1));
/* 135 */         if (smj_bufferedRow_1 != null) {
/* 136 */           boolean smj_isNull_7 = true;
/* 137 */           boolean smj_value_9 = false;
/* 138 */
/* 139 */           if (!smj_isNull_5) {
/* 140 */             if (!smj_isNull_3) {
/* 141 */               smj_isNull_7 = false; // resultCode could change nullability.
/* 142 */               smj_value_9 = smj_value_7 == smj_value_5;
/* 143 */
/* 144 */             }
/* 145 */
/* 146 */           }
/* 147 */           boolean smj_isNull_6 = smj_isNull_7;
/* 148 */           boolean smj_value_8 = false;
/* 149 */
/* 150 */           if (!smj_isNull_7) {
/* 151 */             smj_value_8 = !(smj_value_9);
/* 152 */           }
/* 153 */           if (smj_isNull_6 || !smj_value_8) {
/* 154 */             continue;
/* 155 */           }
/* 156 */         }
/* 157 */
/* 158 */         if (!smj_loaded_0) {
/* 159 */           smj_loaded_0 = true;
/* 160 */           smj_isNull_2 = smj_streamedRow_0.isNullAt(0);
/* 161 */           smj_value_4 = smj_isNull_2 ? -1 : (smj_streamedRow_0.getInt(0));
/* 162 */         }
/* 163 */         wholestagecodegen_hasOutputRow_0 = true;
/* 164 */
/* 165 */         ((org.apache.spark.sql.execution.metric.SQLMetric) references[0] /* numOutputRows */).add(1);
/* 166 */
/* 167 */         smj_mutableStateArray_0[0].reset();
/* 168 */
/* 169 */         smj_mutableStateArray_0[0].zeroOutNullBytes();
/* 170 */
/* 171 */         if (smj_isNull_2) {
/* 172 */           smj_mutableStateArray_0[0].setNullAt(0);
/* 173 */         } else {
/* 174 */           smj_mutableStateArray_0[0].write(0, smj_value_4);
/* 175 */         }
/* 176 */
/* 177 */         if (smj_isNull_3) {
/* 178 */           smj_mutableStateArray_0[0].setNullAt(1);
/* 179 */         } else {
/* 180 */           smj_mutableStateArray_0[0].write(1, smj_value_5);
/* 181 */         }
/* 182 */         append((smj_mutableStateArray_0[0].getRow()).copy());
/* 183 */
/* 184 */       }
/* 185 */       if (shouldStop()) return;
/* 186 */     }
/* 187 */     ((org.apache.spark.sql.execution.joins.SortMergeJoinExec) references[1] /* plan */).cleanupResources();
/* 188 */   }
/* 189 */
/* 190 */ }

== Subtree 9 / 13 (maxMethodCodeSize:154; maxConstantPoolSize:134(0.20% used); numInnerClasses:0) ==
*(9) Sort [orderkey#420 ASC NULLS FIRST], false, 0
+- AQEShuffleRead coalesced
   +- ShuffleQueryStage 3
      +- Exchange hashpartitioning(orderkey#420, 200), ENSURE_REQUIREMENTS, [plan_id=3611]
         +- *(3) Project [orderkey#420, suppkey#422]
            +- *(3) Filter ((isnotnull(receiptdate#432) AND isnotnull(commitdate#431)) AND (receiptdate#432 > commitdate#431))
               +- FileScan csv [orderkey#420,suppkey#422,commitdate#431,receiptdate#432] Batched: false, DataFilters: [isnotnull(receiptdate#432), isnotnull(commitdate#431), (receiptdate#432 > commitdate#431)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/tpch-spark/data/lineitem.tbl], PartitionFilters: [], PushedFilters: [IsNotNull(receiptdate), IsNotNull(commitdate)], ReadSchema: struct<orderkey:int,suppkey:int,commitdate:date,receiptdate:date>

Generated code:
/* 001 */ public Object generate(Object[] references) {
/* 002 */   return new GeneratedIteratorForCodegenStage9(references);
/* 003 */ }
/* 004 */
/* 005 */ 