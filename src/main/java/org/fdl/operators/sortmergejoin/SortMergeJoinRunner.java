package org.fdl.operators.sortmergejoin;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.SortOrder;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.Utils;
import org.fdl.operators.RunMode;
import org.fdl.operators.sort.SortExec;
import scala.collection.immutable.Seq;

import java.util.List;

public class SortMergeJoinRunner {

//    private StructType schema;
    private final List<UnsafeRow> firstTable;
    private final List<UnsafeRow> secondTable;
    private final int firstKey;
    private final int secondKey;

    public SortMergeJoinRunner(List<UnsafeRow> firstTable, List<UnsafeRow> secondTable, int firstKey, int secondKey) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;

        this.firstKey = firstKey;
        this.secondKey = secondKey;
    }

    public void run(RunMode runMode) {
        boolean runCPU = runMode == RunMode.MULTICORE;

        SortMergeJoin sortMergeJoin = new SortMergeJoin(
                this.firstTable,
                this.secondTable,
                this.firstKey,
                this.secondKey,
                runCPU
        );

        sortMergeJoin.run();

        System.out.println("SortMergeJoin time: " + sortMergeJoin.getExecutionTime());
    }
}
