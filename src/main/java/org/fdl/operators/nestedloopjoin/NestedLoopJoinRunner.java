package org.fdl.operators.nestedloopjoin;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.RunMode;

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

    public void run(RunMode runMode) {
        switch (runMode) {
            case SINGLECORE -> runJoin(true);
            case TORNADO -> runJoin(false);
            case MULTICORE -> System.out.println("Not implemented!");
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
        if (runCPU) {
            joiner.run();
        } else {
            joiner.runTornadoJoin();
        }
        long joinTime = System.nanoTime() - start;

        List<InternalRow> results = joiner.getJoinedTable();
        System.out.println("Total join results: " + results.size());
        System.out.println("Middle: " + results.get(results.size() / 2).getInt(0));
        try (BufferedWriter writer = new BufferedWriter(new FileWriter("joinResults.txt"))) {
            for (InternalRow row : results) {
                writer.write(Integer.toString(row.getInt(0)));
                writer.newLine();
            }
        } catch (IOException e) {
            e.printStackTrace();
        }

        System.out.println("Total Join time: " + joinTime);
        if (!runCPU) {
            System.out.println("Total TornadoVM Data Generation time: " + joiner.getTornadoDataGenerationTime());
            System.out.println("Total TornadoVM execution time: " + joiner.getExecutionTime());
        }
    }
}