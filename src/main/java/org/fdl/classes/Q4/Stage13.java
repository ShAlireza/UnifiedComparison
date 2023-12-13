package org.fdl.classes;

/* 005 */ // codegenStageId=13
/* 006 */ final class GeneratedIteratorForCodegenStage13 extends org.apache.spark.sql.execution.BufferedRowIterator {
    /* 007 */   private Object[] references;
    /* 008 */   private scala.collection.Iterator[] inputs;
    /* 009 */   private scala.collection.Iterator smj_streamedInput_0;
    /* 010 */   private scala.collection.Iterator smj_bufferedInput_0;
    /* 011 */   private InternalRow smj_streamedRow_0;
    /* 012 */   private InternalRow smj_bufferedRow_0;
    /* 013 */   private long smj_value_2;
    /* 014 */   private org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray smj_matches_0;
    /* 015 */   private long smj_value_3;
    /* 016 */   private boolean wholestagecodegen_initJoin_0;
    /* 017 */   private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] smj_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[2];
    /* 018 */
    /* 019 */   public GeneratedIteratorForCodegenStage13(Object[] references) {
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
        /* 030 */     smj_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(4, 32);
        /* 031 */     smj_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 32);
        /* 032 */
        /* 033 */   }
    /* 034 */
    /* 035 */   private boolean smj_findNextJoinRows_0(
            /* 036 */     scala.collection.Iterator streamedIter,
            /* 037 */     scala.collection.Iterator bufferedIter) {
        /* 038 */     smj_streamedRow_0 = null;
        /* 039 */     int comp = 0;
        /* 040 */     while (smj_streamedRow_0 == null) {
            /* 041 */       if (!streamedIter.hasNext()) return false;
            /* 042 */       smj_streamedRow_0 = (InternalRow) streamedIter.next();
            /* 043 */       long smj_value_0 = smj_streamedRow_0.getLong(2);
            /* 044 */       if (false) {
                /* 045 */         smj_streamedRow_0 = null;
                /* 046 */         continue;
                /* 047 */
                /* 048 */       }
            /* 049 */       if (!smj_matches_0.isEmpty()) {
                /* 050 */         comp = 0;
                /* 051 */         if (comp == 0) {
                    /* 052 */           comp = (smj_value_0 > smj_value_3 ? 1 : smj_value_0 < smj_value_3 ? -1 : 0);
                    /* 053 */         }
                /* 054 */
                /* 055 */         if (comp == 0) {
                    /* 056 */           return true;
                    /* 057 */         }
                /* 058 */         smj_matches_0.clear();
                /* 059 */       }
            /* 060 */
            /* 061 */       do {
                /* 062 */         if (smj_bufferedRow_0 == null) {
                    /* 063 */           if (!bufferedIter.hasNext()) {
                        /* 064 */             smj_value_3 = smj_value_0;
                        /* 065 */             return !smj_matches_0.isEmpty();
                        /* 066 */           }
                    /* 067 */           smj_bufferedRow_0 = (InternalRow) bufferedIter.next();
                    /* 068 */           long smj_value_1 = smj_bufferedRow_0.getLong(0);
                    /* 069 */           if (false) {
                        /* 070 */             smj_bufferedRow_0 = null;
                        /* 071 */             continue;
                        /* 072 */           }
                    /* 073 */           smj_value_2 = smj_value_1;
                    /* 074 */         }
                /* 075 */
                /* 076 */         comp = 0;
                /* 077 */         if (comp == 0) {
                    /* 078 */           comp = (smj_value_0 > smj_value_2 ? 1 : smj_value_0 < smj_value_2 ? -1 : 0);
                    /* 079 */         }
                /* 080 */
                /* 081 */         if (comp > 0) {
                    /* 082 */           smj_bufferedRow_0 = null;
                    /* 083 */         } else if (comp < 0) {
                    /* 084 */           if (!smj_matches_0.isEmpty()) {
                        /* 085 */             smj_value_3 = smj_value_0;
                        /* 086 */             return true;
                        /* 087 */           } else {
                        /* 088 */             smj_streamedRow_0 = null;
                        /* 089 */           }
                    /* 090 */         } else {
                    /* 091 */           smj_matches_0.add((UnsafeRow) smj_bufferedRow_0);
                    /* 092 */           smj_bufferedRow_0 = null;
                    /* 093 */         }
                /* 094 */       } while (smj_streamedRow_0 != null);
            /* 095 */     }
        /* 096 */     return false; // unreachable
        /* 097 */   }
    /* 098 */
    /* 099 */   protected void processNext() throws java.io.IOException {
        /* 100 */     if (!wholestagecodegen_initJoin_0) {
            /* 101 */       wholestagecodegen_initJoin_0 = true;
            /* 102 */
            /* 103 */       ((org.apache.spark.sql.execution.joins.SortMergeJoinExec) references[1] /* plan */).getTaskContext().addTaskCompletionListener(
                    /* 104 */         new org.apache.spark.util.TaskCompletionListener() {
                        /* 105 */           @Override
                        /* 106 */           public void onTaskCompletion(org.apache.spark.TaskContext context) {
                            /* 107 */             ((org.apache.spark.sql.execution.metric.SQLMetric) references[2] /* spillSize */).add(smj_matches_0.spillSize());
                            /* 108 */           }
                        /* 109 */         });
            /* 110 */
            /* 111 */     }
        /* 112 */
        /* 113 */     while (smj_findNextJoinRows_0(smj_streamedInput_0, smj_bufferedInput_0)) {
            /* 114 */       boolean smj_isNull_2 = false;
            /* 115 */       UTF8String smj_value_4 = null;
            /* 116 */
            /* 117 */       long smj_value_5 = -1L;
            /* 118 */       long smj_value_6 = -1L;
            /* 119 */       smj_isNull_2 = smj_streamedRow_0.isNullAt(0);
            /* 120 */       smj_value_4 = smj_isNull_2 ? null : (smj_streamedRow_0.getUTF8String(0));
            /* 121 */       smj_value_5 = smj_streamedRow_0.getLong(1);
            /* 122 */       smj_value_6 = smj_streamedRow_0.getLong(2);
            /* 123 */       scala.collection.Iterator<UnsafeRow> smj_iterator_0 = smj_matches_0.generateIterator();
            /* 124 */
            /* 125 */       while (smj_iterator_0.hasNext()) {
                /* 126 */         InternalRow smj_bufferedRow_1 = (InternalRow) smj_iterator_0.next();
                /* 127 */
                /* 128 */         ((org.apache.spark.sql.execution.metric.SQLMetric) references[0] /* numOutputRows */).add(1);
                /* 129 */
                /* 130 */         // common sub-expressions
                /* 131 */
                /* 132 */         smj_mutableStateArray_0[1].reset();
                /* 133 */
                /* 134 */         smj_mutableStateArray_0[1].zeroOutNullBytes();
                /* 135 */
                /* 136 */         if (smj_isNull_2) {
                    /* 137 */           smj_mutableStateArray_0[1].setNullAt(0);
                    /* 138 */         } else {
                    /* 139 */           smj_mutableStateArray_0[1].write(0, smj_value_4);
                    /* 140 */         }
                /* 141 */
                /* 142 */         smj_mutableStateArray_0[1].write(1, smj_value_6);
                /* 143 */
                /* 144 */         smj_mutableStateArray_0[1].write(2, smj_value_5);
                /* 145 */         append((smj_mutableStateArray_0[1].getRow()).copy());
                /* 146 */
                /* 147 */       }
            /* 148 */       if (shouldStop()) return;
            /* 149 */     }
        /* 150 */     ((org.apache.spark.sql.execution.joins.SortMergeJoinExec) references[1] /* plan */).cleanupResources();
        /* 151 */   }
    /* 152 */
    /* 153 */ }

