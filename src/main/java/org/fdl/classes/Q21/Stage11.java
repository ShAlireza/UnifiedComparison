// codegenStageId=11
/* 006 */ final class GeneratedIteratorForCodegenStage11 extends org.apache.spark.sql.execution.BufferedRowIterator {
/* 007 */   private Object[] references;
/* 008 */   private scala.collection.Iterator[] inputs;
/* 009 */   private boolean sort_needToSort_0;
/* 010 */   private org.apache.spark.sql.execution.UnsafeExternalRowSorter sort_sorter_0;
/* 011 */   private org.apache.spark.executor.TaskMetrics sort_metrics_0;
/* 012 */   private scala.collection.Iterator<UnsafeRow> sort_sortedIter_0;
/* 013 */   private scala.collection.Iterator inputadapter_input_0;
/* 014 */
/* 015 */   public GeneratedIteratorForCodegenStage11(Object[] references) {
/* 016 */     this.references = references;
/* 017 */   }
/* 018 */
/* 019 */   public void init(int index, scala.collection.Iterator[] inputs) {
/* 020 */     partitionIndex = index;
/* 021 */     this.inputs = inputs;
/* 022 */     sort_needToSort_0 = true;
/* 023 */     sort_sorter_0 = ((org.apache.spark.sql.execution.SortExec) references[0] /* plan */).createSorter();
/* 024 */     sort_metrics_0 = org.apache.spark.TaskContext.get().taskMetrics();
/* 025 */
/* 026 */     inputadapter_input_0 = inputs[0];
/* 027 */
/* 028 */   }
/* 029 */
/* 030 */   private void sort_addToSorter_0() throws java.io.IOException {
/* 031 */     while ( inputadapter_input_0.hasNext()) {
/* 032 */       InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();
/* 033 */
/* 034 */       sort_sorter_0.insertRow((UnsafeRow)inputadapter_row_0);
/* 035 */       // shouldStop check is eliminated
/* 036 */     }
/* 037 */
/* 038 */   }
/* 039 */
/* 040 */   protected void processNext() throws java.io.IOException {
/* 041 */     if (sort_needToSort_0) {
/* 042 */       long sort_spillSizeBefore_0 = sort_metrics_0.memoryBytesSpilled();
/* 043 */       sort_addToSorter_0();
/* 044 */       sort_sortedIter_0 = sort_sorter_0.sort();
/* 045 */       ((org.apache.spark.sql.execution.metric.SQLMetric) references[3] /* sortTime */).add(sort_sorter_0.getSortTimeNanos() / 1000000);
/* 046 */       ((org.apache.spark.sql.execution.metric.SQLMetric) references[1] /* peakMemory */).add(sort_sorter_0.getPeakMemoryUsage());
/* 047 */       ((org.apache.spark.sql.execution.metric.SQLMetric) references[2] /* spillSize */).add(sort_metrics_0.memoryBytesSpilled() - sort_spillSizeBefore_0);
/* 048 */       sort_metrics_0.incPeakExecutionMemory(sort_sorter_0.getPeakMemoryUsage());
/* 049 */       sort_needToSort_0 = false;
/* 050 */     }
/* 051 */
/* 052 */     while ( sort_sortedIter_0.hasNext()) {
/* 053 */       UnsafeRow sort_outputRow_0 = (UnsafeRow)sort_sortedIter_0.next();
/* 054 */
/* 055 */       append(sort_outputRow_0);
/* 056 */
/* 057 */       if (shouldStop()) return;
/* 058 */     }
/* 059 */   }
/* 060 */
/* 061 */ }

== Subtree 12 / 13 (maxMethodCodeSize:373; maxConstantPoolSize:362(0.55% used); numInnerClasses:3) ==
*(12) HashAggregate(keys=[name#102], functions=[partial_count(1)], output=[name#102, count#440L])
+- *(12) Project [name#102]
   +- *(12) BroadcastHashJoin [nationkey#104], [nationkey#189], Inner, BuildRight, false
      :- *(12) Project [name#102, nationkey#104]
      :  +- *(12) SortMergeJoin [orderkey#17], [orderkey#142], Inner
      :     :- *(10) Project [name#102, nationkey#104, orderkey#17]
      :     :  +- *(10) BroadcastHashJoin [suppkey#101], [suppkey#19], Inner, BuildLeft, false
      :     :     :- BroadcastQueryStage 0
      :     :     :  +- BroadcastExchange HashedRelationBroadcastMode(List(cast(input[0, int, false] as bigint)),false), [plan_id=3582]
      :     :     :     +- *(1) Filter (isnotnull(suppkey#101) AND isnotnull(nationkey#104))
      :     :     :        +- FileScan csv [suppkey#101,name#102,nationkey#104] Batched: false, DataFilters: [isnotnull(suppkey#101), isnotnull(nationkey#104)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/tpch-spark/data/supplier.tbl], PartitionFilters: [], PushedFilters: [IsNotNull(suppkey), IsNotNull(nationkey)], ReadSchema: struct<suppkey:int,name:string,nationkey:int>
      :     :     +- *(10) SortMergeJoin [orderkey#17], [orderkey#420], LeftAnti, NOT (suppkey#422 = suppkey#19)
      :     :        :- *(8) SortMergeJoin [orderkey#17], [orderkey#403], LeftSemi, NOT (suppkey#405 = suppkey#19)
      :     :        :  :- *(6) Sort [orderkey#17 ASC NULLS FIRST], false, 0
      :     :        :  :  +- AQEShuffleRead coalesced
      :     :        :  :     +- ShuffleQueryStage 1
      :     :        :  :        +- Exchange hashpartitioning(orderkey#17, 200), ENSURE_REQUIREMENTS, [plan_id=3593]
      :     :        :  :           +- *(2) Project [orderkey#17, suppkey#19]
      :     :        :  :              +- *(2) Filter ((((isnotnull(receiptdate#29) AND isnotnull(commitdate#28)) AND (receiptdate#29 > commitdate#28)) AND isnotnull(suppkey#19)) AND isnotnull(orderkey#17))
      :     :        :  :                 +- FileScan csv [orderkey#17,suppkey#19,commitdate#28,receiptdate#29] Batched: false, DataFilters: [isnotnull(receiptdate#29), isnotnull(commitdate#28), (receiptdate#29 > commitdate#28), isnotnull..., Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/tpch-spark/data/lineitem.tbl], PartitionFilters: [], PushedFilters: [IsNotNull(receiptdate), IsNotNull(commitdate), IsNotNull(suppkey), IsNotNull(orderkey)], ReadSchema: struct<orderkey:int,suppkey:int,commitdate:date,receiptdate:date>
      :     :        :  +- *(7) Sort [orderkey#403 ASC NULLS FIRST], false, 0
      :     :        :     +- AQEShuffleRead coalesced
      :     :        :        +- ShuffleQueryStage 2
      :     :        :           +- Exchange hashpartitioning(orderkey#403, 200), ENSURE_REQUIREMENTS, [plan_id=2693]
      :     :        :              +- FileScan csv [orderkey#403,suppkey#405] Batched: false, DataFilters: [], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/tpch-spark/data/lineitem.tbl], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<orderkey:int,suppkey:int>
      :     :        +- *(9) Sort [orderkey#420 ASC NULLS FIRST], false, 0
      :     :           +- AQEShuffleRead coalesced
      :     :              +- ShuffleQueryStage 3
      :     :                 +- Exchange hashpartitioning(orderkey#420, 200), ENSURE_REQUIREMENTS, [plan_id=3611]
      :     :                    +- *(3) Project [orderkey#420, suppkey#422]
      :     :                       +- *(3) Filter ((isnotnull(receiptdate#432) AND isnotnull(commitdate#431)) AND (receiptdate#432 > commitdate#431))
      :     :                          +- FileScan csv [orderkey#420,suppkey#422,commitdate#431,receiptdate#432] Batched: false, DataFilters: [isnotnull(receiptdate#432), isnotnull(commitdate#431), (receiptdate#432 > commitdate#431)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/tpch-spark/data/lineitem.tbl], PartitionFilters: [], PushedFilters: [IsNotNull(receiptdate), IsNotNull(commitdate)], ReadSchema: struct<orderkey:int,suppkey:int,commitdate:date,receiptdate:date>
      :     +- *(11) Sort [orderkey#142 ASC NULLS FIRST], false, 0
      :        +- AQEShuffleRead coalesced
      :           +- ShuffleQueryStage 4
      :              +- Exchange hashpartitioning(orderkey#142, 200), ENSURE_REQUIREMENTS, [plan_id=3629]
      :                 +- *(4) Project [orderkey#142]
      :                    +- *(4) Filter ((isnotnull(orderstatus#144) AND (orderstatus#144 = F)) AND isnotnull(orderkey#142))
      :                       +- FileScan csv [orderkey#142,orderstatus#144] Batched: false, DataFilters: [isnotnull(orderstatus#144), (orderstatus#144 = F), isnotnull(orderkey#142)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/tpch-spark/data/orders.tbl], PartitionFilters: [], PushedFilters: [IsNotNull(orderstatus), EqualTo(orderstatus,F), IsNotNull(orderkey)], ReadSchema: struct<orderkey:int,orderstatus:string>
      +- BroadcastQueryStage 5
         +- BroadcastExchange HashedRelationBroadcastMode(List(cast(input[0, int, true] as bigint)),false), [plan_id=3646]
            +- *(5) Project [nationkey#189]
               +- *(5) Filter ((isnotnull(name#190) AND (name#190 = SAUDI ARABIA)) AND isnotnull(nationkey#189))
                  +- FileScan csv [nationkey#189,name#190] Batched: false, DataFilters: [isnotnull(name#190), (name#190 = SAUDI ARABIA), isnotnull(nationkey#189)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/opt/tpch-spark/data/nation.tbl], PartitionFilters: [], PushedFilters: [IsNotNull(name), EqualTo(name,SAUDI ARABIA), IsNotNull(nationkey)], ReadSchema: struct<nationkey:int,name:string>

Generated code:
/* 001 */ public Object generate(Object[] references) {
/* 002 */   return new GeneratedIteratorForCodegenStage12(references);
/* 003 */ }
/* 004 */
/* 005 */ 