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
    private final CSVFileFormat[] csvFileFormats;
    private final int firstKey;
    private final int secondKey;

    public NestedLoopJoinRunner(
            List<InternalRow> firstTable,
            List<InternalRow> secondTable,
            int firstKey,
            int secondKey
    ) {
        this(firstTable, secondTable, null, firstKey, secondKey);
    }

    public NestedLoopJoinRunner(
            List<InternalRow> firstTable,
            CSVFileFormat[] csvFileFormats,
            int firstKey,
            int secondKey
    ) {
        this(firstTable, null, csvFileFormats, firstKey, secondKey);
    }

    public NestedLoopJoinRunner(
            List<InternalRow> firstTable,
            List<InternalRow> secondTable,
            CSVFileFormat[] csvFileFormats,
            int firstKey,
            int secondKey
    ) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;
        this.csvFileFormats = csvFileFormats;
        this.firstKey = firstKey;
        this.secondKey = secondKey;
    }

    public void run(RunMode runMode) {
        switch (runMode) {
            case MULTICORE -> runJoin(true);
            case DEVICE -> runJoin(false);
            default -> System.out.println("Default!");
        }
    }

    public void runJoin(boolean runCPU) {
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
        if (!runCPU) {
            System.out.println("Total TornadoVM Data Generation time: " + joiner.getTornadoDataGenerationTime());
            System.out.println("Total TornadoVM execution time: " + joiner.getExecutionTime());
        }
    }
}