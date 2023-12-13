package org.fdl.classes;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.unsafe.Platform;
import org.apache.spark.unsafe.types.UTF8String;

// codegenStageId=12
/* 006 */ final class GeneratedIteratorForCodegenStage12 extends org.apache.spark.sql.execution.BufferedRowIterator {
/* 007 */   private Object[] references;
/* 008 */   private scala.collection.Iterator[] inputs;
/* 009 */   private boolean hashAgg_initAgg_0;
/* 010 */   private boolean hashAgg_bufIsNull_0;
/* 011 */   private long hashAgg_bufValue_0;
/* 012 */   private hashAgg_FastHashMap_0 hashAgg_fastHashMap_0;
/* 013 */   private org.apache.spark.unsafe.KVIterator<UnsafeRow, UnsafeRow> hashAgg_fastHashMapIter_0;
/* 014 */   private org.apache.spark.unsafe.KVIterator hashAgg_mapIter_0;
/* 015 */   private org.apache.spark.sql.execution.UnsafeFixedWidthAggregationMap hashAgg_hashMap_0;
/* 016 */   private org.apache.spark.sql.execution.UnsafeKVExternalSorter hashAgg_sorter_0;
/* 017 */   private scala.collection.Iterator smj_streamedInput_0;
/* 018 */   private scala.collection.Iterator smj_bufferedInput_0;
/* 019 */   private InternalRow smj_streamedRow_0;
/* 020 */   private InternalRow smj_bufferedRow_0;
/* 021 */   private int smj_value_2;
/* 022 */   private org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray smj_matches_0;
/* 023 */   private int smj_value_3;
/* 024 */   private org.apache.spark.sql.execution.joins.LongHashedRelation bhj_relation_0;
/* 025 */   private boolean hashAgg_initJoin_0;
/* 026 */   private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] smj_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[7];
/* 027 */
/* 028 */   public GeneratedIteratorForCodegenStage12(Object[] references) {
/* 029 */     this.references = references;
/* 030 */   }
/* 031 */
/* 032 */   public void init(int index, scala.collection.Iterator[] inputs) {
/* 033 */     partitionIndex = index;
/* 034 */     this.inputs = inputs;
/* 035 */     wholestagecodegen_init_0_0();
/* 036 */     wholestagecodegen_init_0_1();
/* 037 */
/* 038 */   }
/* 039 */
/* 040 */   public class hashAgg_FastHashMap_0 {
/* 041 */     private org.apache.spark.sql.catalyst.expressions.RowBasedKeyValueBatch batch;
/* 042 */     private int[] buckets;
/* 043 */     private int capacity = 1 << 16;
/* 044 */     private double loadFactor = 0.5;
/* 045 */     private int numBuckets = (int) (capacity / loadFactor);
/* 046 */     private int maxSteps = 2;
/* 047 */     private int numRows = 0;
/* 048 */     private Object emptyVBase;
/* 049 */     private long emptyVOff;
/* 050 */     private int emptyVLen;
/* 051 */     private boolean isBatchFull = false;
/* 052 */     private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter agg_rowWriter;
/* 053 */
/* 054 */     public hashAgg_FastHashMap_0(
/* 055 */       org.apache.spark.memory.TaskMemoryManager taskMemoryManager,
/* 056 */       InternalRow emptyAggregationBuffer) {
/* 057 */       batch = org.apache.spark.sql.catalyst.expressions.RowBasedKeyValueBatch
/* 058 */       .allocate(((org.apache.spark.sql.types.StructType) references[1] /* keySchemaTerm */), ((org.apache.spark.sql.types.StructType) references[2] /* valueSchemaTerm */), taskMemoryManager, capacity);
/* 059 */
/* 060 */       final UnsafeProjection valueProjection = UnsafeProjection.create(((org.apache.spark.sql.types.StructType) references[2] /* valueSchemaTerm */));
/* 061 */       final byte[] emptyBuffer = valueProjection.apply(emptyAggregationBuffer).getBytes();
/* 062 */
/* 063 */       emptyVBase = emptyBuffer;
/* 064 */       emptyVOff = Platform.BYTE_ARRAY_OFFSET;
/* 065 */       emptyVLen = emptyBuffer.length;
/* 066 */
/* 067 */       agg_rowWriter = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(
/* 068 */         1, 32);
/* 069 */
/* 070 */       buckets = new int[numBuckets];
/* 071 */       java.util.Arrays.fill(buckets, -1);
/* 072 */     }
/* 073 */
/* 074 */     public org.apache.spark.sql.catalyst.expressions.UnsafeRow findOrInsert(UTF8String hashAgg_key_0) {
/* 075 */       long h = hash(hashAgg_key_0);
/* 076 */       int step = 0;
/* 077 */       int idx = (int) h & (numBuckets - 1);
/* 078 */       while (step < maxSteps) {
/* 079 */         // Return bucket index if it's either an empty slot or already contains the key
/* 080 */         if (buckets[idx] == -1) {
/* 081 */           if (numRows < capacity && !isBatchFull) {
/* 082 */             agg_rowWriter.reset();
/* 083 */             agg_rowWriter.zeroOutNullBytes();
/* 084 */             agg_rowWriter.write(0, hashAgg_key_0);
/* 085 */             org.apache.spark.sql.catalyst.expressions.UnsafeRow agg_result
/* 086 */             = agg_rowWriter.getRow();
/* 087 */             Object kbase = agg_result.getBaseObject();
/* 088 */             long koff = agg_result.getBaseOffset();
/* 089 */             int klen = agg_result.getSizeInBytes();
/* 090 */
/* 091 */             UnsafeRow vRow
/* 092 */             = batch.appendRow(kbase, koff, klen, emptyVBase, emptyVOff, emptyVLen);
/* 093 */             if (vRow == null) {
/* 094 */               isBatchFull = true;
/* 095 */             } else {
/* 096 */               buckets[idx] = numRows++;
/* 097 */             }
/* 098 */             return vRow;
/* 099 */           } else {
/* 100 */             // No more space
/* 101 */             return null;
/* 102 */           }
/* 103 */         } else if (equals(idx, hashAgg_key_0)) {
/* 104 */           return batch.getValueRow(buckets[idx]);
/* 105 */         }
/* 106 */         idx = (idx + 1) & (numBuckets - 1);
/* 107 */         step++;
/* 108 */       }
/* 109 */       // Didn't find it
/* 110 */       return null;
/* 111 */     }
/* 112 */
/* 113 */     private boolean equals(int idx, UTF8String hashAgg_key_0) {
/* 114 */       UnsafeRow row = batch.getKeyRow(buckets[idx]);
/* 115 */       return (row.getUTF8String(0).equals(hashAgg_key_0));
/* 116 */     }
/* 117 */
/* 118 */     private long hash(UTF8String hashAgg_key_0) {
/* 119 */       long hashAgg_hash_0 = 0;
/* 120 */
/* 121 */       int hashAgg_result_0 = 0;
/* 122 */       byte[] hashAgg_bytes_0 = hashAgg_key_0.getBytes();
/* 123 */       for (int i = 0; i < hashAgg_bytes_0.length; i++) {
/* 124 */         int hashAgg_hash_1 = hashAgg_bytes_0[i];
/* 125 */         hashAgg_result_0 = (hashAgg_result_0 ^ (0x9e3779b9)) + hashAgg_hash_1 + (hashAgg_result_0 << 6) + (hashAgg_result_0 >>> 2);
/* 126 */       }
/* 127 */
/* 128 */       hashAgg_hash_0 = (hashAgg_hash_0 ^ (0x9e3779b9)) + hashAgg_result_0 + (hashAgg_hash_0 << 6) + (hashAgg_hash_0 >>> 2);
/* 129 */
/* 130 */       return hashAgg_hash_0;
/* 131 */     }
/* 132 */
/* 133 */     public org.apache.spark.unsafe.KVIterator<UnsafeRow, UnsafeRow> rowIterator() {
/* 134 */       return batch.rowIterator();
/* 135 */     }
/* 136 */
/* 137 */     public void close() {
/* 138 */       batch.close();
/* 139 */     }
/* 140 */
/* 141 */   }
/* 142 */
/* 143 */   private void hashAgg_doAggregateWithKeys_0() throws java.io.IOException {
/* 144 */     if (!hashAgg_initJoin_0) {
/* 145 */       hashAgg_initJoin_0 = true;
/* 146 */
///* 147 */       ((org.apache.spark.sql.execution.joins.SortMergeJoinExec) references[10] /* plan */).getTaskContext().addTaskCompletionListener(
///* 148 */         new org.apache.spark.util.TaskCompletionListener() {
///* 149 */           @Override
///* 150 */           public void onTaskCompletion(org.apache.spark.TaskContext context) {
///* 151 */             ((org.apache.spark.sql.execution.metric.SQLMetric) references[11] /* spillSize */).add(smj_matches_0.spillSize());
///* 152 */           }
///* 153 */         });
/* 154 */
/* 155 */     }
/* 156 */
/* 157 */     while (smj_findNextJoinRows_0(smj_streamedInput_0, smj_bufferedInput_0)) {
/* 158 */       boolean smj_isNull_2 = false;
/* 159 */       UTF8String smj_value_4 = null;
/* 160 */
/* 161 */       boolean smj_isNull_3 = false;
/* 162 */       int smj_value_5 = -1;
/* 163 */
/* 164 */       boolean smj_isNull_4 = false;
/* 165 */       int smj_value_6 = -1;
/* 166 */
/* 167 */       smj_isNull_2 = smj_streamedRow_0.isNullAt(0);
/* 168 */       smj_value_4 = smj_isNull_2 ? null : (smj_streamedRow_0.getUTF8String(0));
/* 169 */       smj_isNull_3 = smj_streamedRow_0.isNullAt(1);
/* 170 */       smj_value_5 = smj_isNull_3 ? -1 : (smj_streamedRow_0.getInt(1));
/* 171 */       smj_isNull_4 = smj_streamedRow_0.isNullAt(2);
/* 172 */       smj_value_6 = smj_isNull_4 ? -1 : (smj_streamedRow_0.getInt(2));
/* 173 */       scala.collection.Iterator<UnsafeRow> smj_iterator_0 = smj_matches_0.generateIterator();
/* 174 */
/* 175 */       while (smj_iterator_0.hasNext()) {
/* 176 */         InternalRow smj_bufferedRow_1 = (InternalRow) smj_iterator_0.next();
/* 177 */
///* 178 */         ((org.apache.spark.sql.execution.metric.SQLMetric) references[7] /* numOutputRows */).add(1);
/* 179 */
/* 180 */         // common sub-expressions
/* 181 */
/* 182 */         // generate join key for stream side
/* 183 */         boolean bhj_isNull_0 = smj_isNull_3;
/* 184 */         long bhj_value_0 = -1L;
/* 185 */         if (!smj_isNull_3) {
/* 186 */           bhj_value_0 = (long) smj_value_5;
/* 187 */         }
/* 188 */         // find matches from HashedRelation
/* 189 */         UnsafeRow bhj_buildRow_0 = bhj_isNull_0 ? null: (UnsafeRow)bhj_relation_0.getValue(bhj_value_0);
/* 190 */         if (bhj_buildRow_0 != null) {
/* 191 */           {
///* 192 */             ((org.apache.spark.sql.execution.metric.SQLMetric) references[9] /* numOutputRows */).add(1);
/* 193 */
/* 194 */             // common sub-expressions
/* 195 */
/* 196 */             hashAgg_doConsume_0(smj_value_4, smj_isNull_2);
/* 197 */
/* 198 */           }
/* 199 */         }
/* 200 */
/* 201 */       }
/* 202 */       if (shouldStop()) return;
/* 203 */     }
/* 204 */     ((org.apache.spark.sql.execution.joins.SortMergeJoinExec) references[10] /* plan */).cleanupResources();
/* 205 */
/* 206 */     hashAgg_fastHashMapIter_0 = hashAgg_fastHashMap_0.rowIterator();
/* 207 */     hashAgg_mapIter_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).finishAggregate(hashAgg_hashMap_0, hashAgg_sorter_0, ((org.apache.spark.sql.execution.metric.SQLMetric) references[3] /* peakMemory */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[4] /* spillSize */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[5] /* avgHashProbe */), ((org.apache.spark.sql.execution.metric.SQLMetric) references[6] /* numTasksFallBacked */));
/* 208 */
/* 209 */   }
/* 210 */
/* 211 */   private boolean smj_findNextJoinRows_0(
/* 212 */     scala.collection.Iterator streamedIter,
/* 213 */     scala.collection.Iterator bufferedIter) {
/* 214 */     smj_streamedRow_0 = null;
/* 215 */     int comp = 0;
/* 216 */     while (smj_streamedRow_0 == null) {
/* 217 */       if (!streamedIter.hasNext()) return false;
/* 218 */       smj_streamedRow_0 = (InternalRow) streamedIter.next();
/* 219 */       boolean smj_isNull_0 = smj_streamedRow_0.isNullAt(2);
/* 220 */       int smj_value_0 = smj_isNull_0 ?
/* 221 */       -1 : (smj_streamedRow_0.getInt(2));
/* 222 */       if (smj_isNull_0) {
/* 223 */         smj_streamedRow_0 = null;
/* 224 */         continue;
/* 225 */
/* 226 */       }
/* 227 */       if (!smj_matches_0.isEmpty()) {
/* 228 */         comp = 0;
/* 229 */         if (comp == 0) {
/* 230 */           comp = (smj_value_0 > smj_value_3 ? 1 : smj_value_0 < smj_value_3 ? -1 : 0);
/* 231 */         }
/* 232 */
/* 233 */         if (comp == 0) {
/* 234 */           return true;
/* 235 */         }
/* 236 */         smj_matches_0.clear();
/* 237 */       }
/* 238 */
/* 239 */       do {
/* 240 */         if (smj_bufferedRow_0 == null) {
/* 241 */           if (!bufferedIter.hasNext()) {
/* 242 */             smj_value_3 = smj_value_0;
/* 243 */             return !smj_matches_0.isEmpty();
/* 244 */           }
/* 245 */           smj_bufferedRow_0 = (InternalRow) bufferedIter.next();
/* 246 */           boolean smj_isNull_1 = smj_bufferedRow_0.isNullAt(0);
/* 247 */           int smj_value_1 = smj_isNull_1 ?
/* 248 */           -1 : (smj_bufferedRow_0.getInt(0));
/* 249 */           if (smj_isNull_1) {
/* 250 */             smj_bufferedRow_0 = null;
/* 251 */             continue;
/* 252 */           }
/* 253 */           smj_value_2 = smj_value_1;
/* 254 */         }
/* 255 */
/* 256 */         comp = 0;
/* 257 */         if (comp == 0) {
/* 258 */           comp = (smj_value_0 > smj_value_2 ? 1 : smj_value_0 < smj_value_2 ? -1 : 0);
/* 259 */         }
/* 260 */
/* 261 */         if (comp > 0) {
/* 262 */           smj_bufferedRow_0 = null;
/* 263 */         } else if (comp < 0) {
/* 264 */           if (!smj_matches_0.isEmpty()) {
/* 265 */             smj_value_3 = smj_value_0;
/* 266 */             return true;
/* 267 */           } else {
/* 268 */             smj_streamedRow_0 = null;
/* 269 */           }
/* 270 */         } else {
/* 271 */           smj_matches_0.add((UnsafeRow) smj_bufferedRow_0);
/* 272 */           smj_bufferedRow_0 = null;
/* 273 */         }
/* 274 */       } while (smj_streamedRow_0 != null);
/* 275 */     }
/* 276 */     return false; // unreachable
/* 277 */   }
/* 278 */
/* 279 */   private void hashAgg_doConsume_0(UTF8String hashAgg_expr_0_0, boolean hashAgg_exprIsNull_0_0) throws java.io.IOException {
/* 280 */     UnsafeRow hashAgg_unsafeRowAggBuffer_0 = null;
/* 281 */     UnsafeRow hashAgg_fastAggBuffer_0 = null;
/* 282 */
/* 283 */     if (!hashAgg_exprIsNull_0_0) {
/* 284 */       hashAgg_fastAggBuffer_0 = hashAgg_fastHashMap_0.findOrInsert(
/* 285 */         hashAgg_expr_0_0);
/* 286 */     }
/* 287 */     // Cannot find the key in fast hash map, try regular hash map.
/* 288 */     if (hashAgg_fastAggBuffer_0 == null) {
/* 289 */       // generate grouping key
/* 290 */       smj_mutableStateArray_0[5].reset();
/* 291 */
/* 292 */       smj_mutableStateArray_0[5].zeroOutNullBytes();
/* 293 */
/* 294 */       if (hashAgg_exprIsNull_0_0) {
/* 295 */         smj_mutableStateArray_0[5].setNullAt(0);
/* 296 */       } else {
/* 297 */         smj_mutableStateArray_0[5].write(0, hashAgg_expr_0_0);
/* 298 */       }
/* 299 */       int hashAgg_unsafeRowKeyHash_0 = (smj_mutableStateArray_0[5].getRow()).hashCode();
/* 300 */       if (true) {
/* 301 */         // try to get the buffer from hash map
/* 302 */         hashAgg_unsafeRowAggBuffer_0 =
/* 303 */         hashAgg_hashMap_0.getAggregationBufferFromUnsafeRow((smj_mutableStateArray_0[5].getRow()), hashAgg_unsafeRowKeyHash_0);
/* 304 */       }
/* 305 */       // Can't allocate buffer from the hash map. Spill the map and fallback to sort-based
/* 306 */       // aggregation after processing all input rows.
/* 307 */       if (hashAgg_unsafeRowAggBuffer_0 == null) {
/* 308 */         if (hashAgg_sorter_0 == null) {
/* 309 */           hashAgg_sorter_0 = hashAgg_hashMap_0.destructAndCreateExternalSorter();
/* 310 */         } else {
/* 311 */           hashAgg_sorter_0.merge(hashAgg_hashMap_0.destructAndCreateExternalSorter());
/* 312 */         }
/* 313 */
/* 314 */         // the hash map had be spilled, it should have enough memory now,
/* 315 */         // try to allocate buffer again.
/* 316 */         hashAgg_unsafeRowAggBuffer_0 = hashAgg_hashMap_0.getAggregationBufferFromUnsafeRow(
/* 317 */           (smj_mutableStateArray_0[5].getRow()), hashAgg_unsafeRowKeyHash_0);
/* 318 */         if (hashAgg_unsafeRowAggBuffer_0 == null) {
/* 319 */           // failed to allocate the first page
/* 320 */           throw new org.apache.spark.memory.SparkOutOfMemoryError("No enough memory for aggregation");
/* 321 */         }
/* 322 */       }
/* 323 */
/* 324 */     }
/* 325 */
/* 326 */     // Updates the proper row buffer
/* 327 */     if (hashAgg_fastAggBuffer_0 != null) {
/* 328 */       hashAgg_unsafeRowAggBuffer_0 = hashAgg_fastAggBuffer_0;
/* 329 */     }
/* 330 */
/* 331 */     // common sub-expressions
/* 332 */
/* 333 */     // evaluate aggregate functions and update aggregation buffers
/* 334 */
/* 335 */     long hashAgg_value_6 = hashAgg_unsafeRowAggBuffer_0.getLong(0);
/* 336 */
/* 337 */     long hashAgg_value_5 = -1L;
/* 338 */
/* 339 */     hashAgg_value_5 = hashAgg_value_6 + 1L;
/* 340 */
/* 341 */     hashAgg_unsafeRowAggBuffer_0.setLong(0, hashAgg_value_5);
/* 342 */
/* 343 */   }
/* 344 */
/* 345 */   private void wholestagecodegen_init_0_1() {
/* 346 */     smj_mutableStateArray_0[6] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 32);
/* 347 */
/* 348 */   }
/* 349 */
/* 350 */   private void hashAgg_doAggregateWithKeysOutput_0(UnsafeRow hashAgg_keyTerm_0, UnsafeRow hashAgg_bufferTerm_0)
/* 351 */   throws java.io.IOException {
///* 352 */     ((org.apache.spark.sql.execution.metric.SQLMetric) references[12] /* numOutputRows */).add(1);
/* 353 */
/* 354 */     boolean hashAgg_isNull_7 = hashAgg_keyTerm_0.isNullAt(0);
/* 355 */     UTF8String hashAgg_value_8 = hashAgg_isNull_7 ?
/* 356 */     null : (hashAgg_keyTerm_0.getUTF8String(0));
/* 357 */     long hashAgg_value_9 = hashAgg_bufferTerm_0.getLong(0);
/* 358 */
/* 359 */     smj_mutableStateArray_0[6].reset();
/* 360 */
/* 361 */     smj_mutableStateArray_0[6].zeroOutNullBytes();
/* 362 */
/* 363 */     if (hashAgg_isNull_7) {
/* 364 */       smj_mutableStateArray_0[6].setNullAt(0);
/* 365 */     } else {
/* 366 */       smj_mutableStateArray_0[6].write(0, hashAgg_value_8);
/* 367 */     }
/* 368 */
/* 369 */     smj_mutableStateArray_0[6].write(1, hashAgg_value_9);
/* 370 */     append((smj_mutableStateArray_0[6].getRow()));
/* 371 */
/* 372 */   }
/* 373 */
/* 374 */   protected void processNext() throws java.io.IOException {
/* 375 */     if (!hashAgg_initAgg_0) {
/* 376 */       hashAgg_initAgg_0 = true;
/* 377 */       hashAgg_fastHashMap_0 = new hashAgg_FastHashMap_0(((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).getTaskContext().taskMemoryManager(), ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).getEmptyAggregationBuffer());
/* 378 */
/* 379 */       ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).getTaskContext().addTaskCompletionListener(
/* 380 */         new org.apache.spark.util.TaskCompletionListener() {
/* 381 */           @Override
/* 382 */           public void onTaskCompletion(org.apache.spark.TaskContext context) {
/* 383 */             hashAgg_fastHashMap_0.close();
/* 384 */           }
/* 385 */         });
/* 386 */
/* 387 */       hashAgg_hashMap_0 = ((org.apache.spark.sql.execution.aggregate.HashAggregateExec) references[0] /* plan */).createHashMap();
/* 388 */       long wholestagecodegen_beforeAgg_0 = System.nanoTime();
/* 389 */       hashAgg_doAggregateWithKeys_0();
///* 390 */       ((org.apache.spark.sql.execution.metric.SQLMetric) references[13] /* aggTime */).add((System.nanoTime() - wholestagecodegen_beforeAgg_0) / 1000000);
/* 391 */     }
/* 392 */     // output the result
/* 393 */
/* 394 */     while ( hashAgg_fastHashMapIter_0.next()) {
/* 395 */       UnsafeRow hashAgg_aggKey_0 = (UnsafeRow) hashAgg_fastHashMapIter_0.getKey();
/* 396 */       UnsafeRow hashAgg_aggBuffer_0 = (UnsafeRow) hashAgg_fastHashMapIter_0.getValue();
/* 397 */       hashAgg_doAggregateWithKeysOutput_0(hashAgg_aggKey_0, hashAgg_aggBuffer_0);
/* 398 */
/* 399 */       if (shouldStop()) return;
/* 400 */     }
/* 401 */     hashAgg_fastHashMap_0.close();
/* 402 */
/* 403 */     while ( hashAgg_mapIter_0.next()) {
/* 404 */       UnsafeRow hashAgg_aggKey_0 = (UnsafeRow) hashAgg_mapIter_0.getKey();
/* 405 */       UnsafeRow hashAgg_aggBuffer_0 = (UnsafeRow) hashAgg_mapIter_0.getValue();
/* 406 */       hashAgg_doAggregateWithKeysOutput_0(hashAgg_aggKey_0, hashAgg_aggBuffer_0);
/* 407 */       if (shouldStop()) return;
/* 408 */     }
/* 409 */     hashAgg_mapIter_0.close();
/* 410 */     if (hashAgg_sorter_0 == null) {
/* 411 */       hashAgg_hashMap_0.free();
/* 412 */     }
/* 413 */   }
/* 414 */
/* 415 */   private void wholestagecodegen_init_0_0() {
/* 416 */     smj_streamedInput_0 = inputs[0];
/* 417 */     smj_bufferedInput_0 = inputs[1];
/* 418 */     smj_matches_0 = new org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray(2147483632, 2147483647);
/* 419 */     smj_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(4, 32);
/* 420 */     smj_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 32);
/* 421 */
/* 422 */     bhj_relation_0 = ((org.apache.spark.sql.execution.joins.LongHashedRelation) ((org.apache.spark.broadcast.TorrentBroadcast) references[8] /* broadcast */).value()).asReadOnlyCopy();
/* 423 */     incPeakExecutionMemory(bhj_relation_0.estimatedSize());
/* 424 */
/* 425 */     smj_mutableStateArray_0[2] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 32);
/* 426 */     smj_mutableStateArray_0[3] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
/* 427 */     smj_mutableStateArray_0[4] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
/* 428 */     smj_mutableStateArray_0[5] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
/* 429 */
/* 430 */   }
/* 431 */
/* 432 */ }