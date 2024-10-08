package org.fdl.operators.nestedloopjoin;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.RunMode;
import org.fdl.operators.scan.csv.CSVFileFormat;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.util.List;

public class NestedLoopJoinRunner {
    private final List<InternalRow> firstTable;
    private final List<InternalRow> secondTable;
    private final int firstKey;
    private final int secondKey;

    public NestedLoopJoinRunner(
            List<InternalRow> firstTable,
            List<InternalRow> secondTable,
            int firstKey,
            int secondKey
    ) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;
        this.firstKey = firstKey;
        this.secondKey = secondKey;
    }

    public void run(boolean runCPU) {
        NestedLoopJoin joiner = new NestedLoopJoin(
                firstTable,
                secondTable,
                firstKey,
                secondKey,
                runCPU
        );

        long start = System.nanoTime();
        joiner.run();
        long joinTime = System.nanoTime() - start;


        System.out.println("Total Join time: " + joinTime);
        System.out.println("Total TornadoVM execution time: " + joiner.getExecutionTime());
        System.out.println("Total TornadoVM Data Generation time: " + joiner.getTornadoDataGenerationTime());
        System.out.println("Final result: " + joiner.getResult().get(0));
    }
}