// codegenStageId=10
/* 006 */ final class GeneratedIteratorForCodegenStage10 extends org.apache.spark.sql.execution.BufferedRowIterator {
/* 007 */   private Object[] references;
/* 008 */   private scala.collection.Iterator[] inputs;
/* 009 */   private scala.collection.Iterator smj_streamedInput_0;
/* 010 */   private scala.collection.Iterator smj_bufferedInput_0;
/* 011 */   private InternalRow smj_streamedRow_0;
/* 012 */   private InternalRow smj_bufferedRow_0;
/* 013 */   private int smj_value_2;
/* 014 */   private org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray smj_matches_0;
/* 015 */   private int smj_value_3;
/* 016 */   private org.apache.spark.sql.execution.joins.LongHashedRelation bhj_relation_0;
/* 017 */   private boolean wholestagecodegen_initJoin_0;
/* 018 */   private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] smj_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[3];
/* 019 */
/* 020 */   public GeneratedIteratorForCodegenStage10(Object[] references) {
/* 021 */     this.references = references;
/* 022 */   }
/* 023 */
/* 024 */   public void init(int index, scala.collection.Iterator[] inputs) {
/* 025 */     partitionIndex = index;
/* 026 */     this.inputs = inputs;
/* 027 */     smj_streamedInput_0 = inputs[0];
/* 028 */     smj_bufferedInput_0 = inputs[1];
/* 029 */
/* 030 */     smj_matches_0 = new org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray(2147483632, 2147483647);
/* 031 */     smj_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);
/* 032 */
/* 033 */     bhj_relation_0 = ((org.apache.spark.sql.execution.joins.LongHashedRelation) ((org.apache.spark.broadcast.TorrentBroadcast) references[1] /* broadcast */).value()).asReadOnlyCopy();
/* 034 */     incPeakExecutionMemory(bhj_relation_0.estimatedSize());
/* 035 */
/* 036 */     smj_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(5, 32);
/* 037 */     smj_mutableStateArray_0[2] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 32);
/* 038 */
/* 039 */   }
/* 040 */
/* 041 */   private boolean smj_findNextJoinRows_0(
/* 042 */     scala.collection.Iterator streamedIter,
/* 043 */     scala.collection.Iterator bufferedIter) {
/* 044 */     smj_streamedRow_0 = null;
/* 045 */     int comp = 0;
/* 046 */     while (smj_streamedRow_0 == null) {
/* 047 */       if (!streamedIter.hasNext()) return false;
/* 048 */       smj_streamedRow_0 = (InternalRow) streamedIter.next();
/* 049 */       boolean smj_isNull_0 = smj_streamedRow_0.isNullAt(0);
/* 050 */       int smj_value_0 = smj_isNull_0 ?
/* 051 */       -1 : (smj_streamedRow_0.getInt(0));
/* 052 */       if (smj_isNull_0) {
/* 053 */         if (!smj_matches_0.isEmpty()) {
/* 054 */           smj_matches_0.clear();
/* 055 */         }
/* 056 */         return false;
/* 057 */
/* 058 */       }
/* 059 */       if (!smj_matches_0.isEmpty()) {
/* 060 */         comp = 0;
/* 061 */         if (comp == 0) {
/* 062 */           comp = (smj_value_0 > smj_value_3 ? 1 : smj_value_0 < smj_value_3 ? -1 : 0);
/* 063 */         }
/* 064 */
/* 065 */         if (comp == 0) {
/* 066 */           return true;
/* 067 */         }
/* 068 */         smj_matches_0.clear();
/* 069 */       }
/* 070 */
/* 071 */       do {
/* 072 */         if (smj_bufferedRow_0 == null) {
/* 073 */           if (!bufferedIter.hasNext()) {
/* 074 */             smj_value_3 = smj_value_0;
/* 075 */             return !smj_matches_0.isEmpty();
/* 076 */           }
/* 077 */           smj_bufferedRow_0 = (InternalRow) bufferedIter.next();
/* 078 */           boolean smj_isNull_1 = smj_bufferedRow_0.isNullAt(0);
/* 079 */           int smj_value_1 = smj_isNull_1 ?
/* 080 */           -1 : (smj_bufferedRow_0.getInt(0));
/* 081 */           if (smj_isNull_1) {
/* 082 */             smj_bufferedRow_0 = null;
/* 083 */             continue;
/* 084 */           }
/* 085 */           smj_value_2 = smj_value_1;
/* 086 */         }
/* 087 */
/* 088 */         comp = 0;
/* 089 */         if (comp == 0) {
/* 090 */           comp = (smj_value_0 > smj_value_2 ? 1 : smj_value_0 < smj_value_2 ? -1 : 0);
/* 091 */         }
/* 092 */
/* 093 */         if (comp > 0) {
/* 094 */           smj_bufferedRow_0 = null;
/* 095 */         } else if (comp < 0) {
/* 096 */           if (!smj_matches_0.isEmpty()) {
/* 097 */             smj_value_3 = smj_value_0;
/* 098 */             return true;
/* 099 */           } else {
/* 100 */             return false;
/* 101 */           }
/* 102 */         } else {
/* 103 */           smj_matches_0.add((UnsafeRow) smj_bufferedRow_0);
/* 104 */           smj_bufferedRow_0 = null;
/* 105 */         }
/* 106 */       } while (smj_streamedRow_0 != null);
/* 107 */     }
/* 108 */     return false; // unreachable
/* 109 */   }
/* 110 */
/* 111 */   protected void processNext() throws java.io.IOException {
/* 112 */     if (!wholestagecodegen_initJoin_0) {
/* 113 */       wholestagecodegen_initJoin_0 = true;
/* 114 */
/* 115 */       ((org.apache.spark.sql.execution.joins.SortMergeJoinExec) references[3] /* plan */).getTaskContext().addTaskCompletionListener(
/* 116 */         new org.apache.spark.util.TaskCompletionListener() {
/* 117 */           @Override
/* 118 */           public void onTaskCompletion(org.apache.spark.TaskContext context) {
/* 119 */             ((org.apache.spark.sql.execution.metric.SQLMetric) references[4] /* spillSize */).add(smj_matches_0.spillSize());
/* 120 */           }
/* 121 */         });
/* 122 */
/* 123 */     }
/* 124 */
/* 125 */     while (smj_streamedInput_0.hasNext()) {
/* 126 */       smj_findNextJoinRows_0(smj_streamedInput_0, smj_bufferedInput_0);
/* 127 */
/* 128 */       boolean smj_isNull_2 = false;
/* 129 */       int smj_value_4 = -1;
/* 130 */
/* 131 */       boolean smj_isNull_3 = false;
/* 132 */       int smj_value_5 = -1;
/* 133 */
/* 134 */       smj_isNull_3 = smj_streamedRow_0.isNullAt(1);
/* 135 */       smj_value_5 = smj_isNull_3 ? -1 : (smj_streamedRow_0.getInt(1));
/* 136 */       scala.collection.Iterator<UnsafeRow> smj_iterator_0 = smj_matches_0.generateIterator();
/* 137 */
/* 138 */       boolean wholestagecodegen_hasMatchedRow_0 = false;
/* 139 */
/* 140 */       while (!wholestagecodegen_hasMatchedRow_0 && smj_iterator_0.hasNext()) {
/* 141 */         InternalRow smj_bufferedRow_1 = (InternalRow) smj_iterator_0.next();
/* 142 */         boolean smj_isNull_5 = smj_bufferedRow_1.isNullAt(1);
/* 143 */         int smj_value_7 = smj_isNull_5 ?
/* 144 */         -1 : (smj_bufferedRow_1.getInt(1));
/* 145 */         if (smj_bufferedRow_1 != null) {
/* 146 */           boolean smj_isNull_7 = true;
/* 147 */           boolean smj_value_9 = false;
/* 148 */
/* 149 */           if (!smj_isNull_5) {
/* 150 */             if (!smj_isNull_3) {
/* 151 */               smj_isNull_7 = false; // resultCode could change nullability.
/* 152 */               smj_value_9 = smj_value_7 == smj_value_5;
/* 153 */
/* 154 */             }
/* 155 */
/* 156 */           }
/* 157 */           boolean smj_isNull_6 = smj_isNull_7;
/* 158 */           boolean smj_value_8 = false;
/* 159 */
/* 160 */           if (!smj_isNull_7) {
/* 161 */             smj_value_8 = !(smj_value_9);
/* 162 */           }
/* 163 */           if (smj_isNull_6 || !smj_value_8) {
/* 164 */             continue;
/* 165 */           }
/* 166 */         }
/* 167 */         wholestagecodegen_hasMatchedRow_0 = true;
/* 168 */       }
/* 169 */
/* 170 */       if (!wholestagecodegen_hasMatchedRow_0) {
/* 171 */         // load all values of streamed row, because the values not in join condition are not
/* 172 */         // loaded yet.
/* 173 */         smj_isNull_2 = smj_streamedRow_0.isNullAt(0);
/* 174 */         smj_value_4 = smj_isNull_2 ? -1 : (smj_streamedRow_0.getInt(0));
/* 175 */
/* 176 */         ((org.apache.spark.sql.execution.metric.SQLMetric) references[0] /* numOutputRows */).add(1);
/* 177 */
/* 178 */         // generate join key for stream side
/* 179 */         boolean bhj_isNull_0 = smj_isNull_3;
/* 180 */         long bhj_value_0 = -1L;
/* 181 */         if (!smj_isNull_3) {
/* 182 */           bhj_value_0 = (long) smj_value_5;
/* 183 */         }
/* 184 */         // find matches from HashedRelation
/* 185 */         UnsafeRow bhj_buildRow_0 = bhj_isNull_0 ? null: (UnsafeRow)bhj_relation_0.getValue(bhj_value_0);
/* 186 */         if (bhj_buildRow_0 != null) {
/* 187 */           {
/* 188 */             ((org.apache.spark.sql.execution.metric.SQLMetric) references[2] /* numOutputRows */).add(1);
/* 189 */
/* 190 */             // common sub-expressions
/* 191 */
/* 192 */             boolean bhj_isNull_3 = bhj_buildRow_0.isNullAt(1);
/* 193 */             UTF8String bhj_value_3 = bhj_isNull_3 ?
/* 194 */             null : (bhj_buildRow_0.getUTF8String(1));
/* 195 */             int bhj_value_4 = bhj_buildRow_0.getInt(2);
/* 196 */             smj_mutableStateArray_0[2].reset();
/* 197 */
/* 198 */             smj_mutableStateArray_0[2].zeroOutNullBytes();
/* 199 */
/* 200 */             if (bhj_isNull_3) {
/* 201 */               smj_mutableStateArray_0[2].setNullAt(0);
/* 202 */             } else {
/* 203 */               smj_mutableStateArray_0[2].write(0, bhj_value_3);
/* 204 */             }
/* 205 */
/* 206 */             if (false) {
/* 207 */               smj_mutableStateArray_0[2].setNullAt(1);
/* 208 */             } else {
/* 209 */               smj_mutableStateArray_0[2].write(1, bhj_value_4);
/* 210 */             }
/* 211 */
/* 212 */             if (smj_isNull_2) {
/* 213 */               smj_mutableStateArray_0[2].setNullAt(2);
/* 214 */             } else {
/* 215 */               smj_mutableStateArray_0[2].write(2, smj_value_4);
/* 216 */             }
/* 217 */             append((smj_mutableStateArray_0[2].getRow()).copy());
/* 218 */
/* 219 */           }
/* 220 */         }
/* 221 */
/* 222 */       }
/* 223 */       if (shouldStop()) return;
/* 224 */     }
/* 225 */     ((org.apache.spark.sql.execution.joins.SortMergeJoinExec) references[3] /* plan */).cleanupResources();
/* 226 */   }
/* 227 */
/* 228 */ }

== Subtree 11 / 13 (maxMethodCodeSize:154; maxConstantPoolSize:134(0.20% used); numInnerClasses:0) ==
*(11) Sort [orderkey#142 ASC NULLS FIRST], false, 0
+- AQEShuffleRead coalesced
   +- ShuffleQueryStage 4
      +- Exchange hashpartitioning(orderkey#142, 200), ENSURE_REQUIREMENTS, [plan_id=3629]
         +- *(4) Project [orderkey#142]
            +- *(4) Filter ((isnotnull(orderstatus#144) AND (orderstatus#144 = F)) AND isnotnull(orderkey#142))
               +- FileScan csv [orderkey#142,orderstatus#144] Batched: false, DataFilters: [isnotnull(orderstatus#144), (orderstatus#144 = F), isnotnull(orderkey#142)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/tpch-spark/data/orders.tbl], PartitionFilters: [], PushedFilters: [IsNotNull(orderstatus), EqualTo(orderstatus,F), IsNotNull(orderkey)], ReadSchema: struct<orderkey:int,orderstatus:string>

Generated code:
/* 001 */ public Object generate(Object[] references) {
/* 002 */   return new GeneratedIteratorForCodegenStage11(references);
/* 003 */ }
/* 004 */
/* 005 */ 