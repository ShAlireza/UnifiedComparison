package org.fdl.operators.hashjoin;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.operators.RunMode;

import java.util.List;

public class HashJoinRunner {
    private final List<InternalRow> firstTable;
    private final List<InternalRow> secondTable;
    private final StructType firstTableSchema;
    private final StructType secondTableSchema;
    private final int firstTableKey;
    private final int secondTableKey;
    private final int hashmapCapacity;

    public HashJoinRunner(
            List<InternalRow> firstTable,
            List<InternalRow> secondTable,
            StructType firstTableSchema,
            StructType secondTableSchema,
            int firstTableKey,
            int secondTableKey,
            int hashmapCapacity
    ) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;

        this.firstTableSchema = firstTableSchema;
        this.secondTableSchema = secondTableSchema;

        this.firstTableKey = firstTableKey;
        this.secondTableKey = secondTableKey;

        this.hashmapCapacity = hashmapCapacity;
    }

    public void run(RunMode runMode) {
        boolean runCPU = runMode == RunMode.MULTICORE;

        HashJoin hashJoin = new HashJoin(
                this.firstTable,
                this.secondTable,
                this.firstTableSchema,
                this.secondTableSchema,
                this.firstTableKey,
                this.secondTableKey,
                this.hashmapCapacity,
                runCPU
        );

        hashJoin.run();
        System.out.println("HashJoin time: " + hashJoin.getExecutionTime());
    }
}
