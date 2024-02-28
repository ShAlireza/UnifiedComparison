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
            case SINGLECORE -> runJoin(true);
            case TORNADO -> runJoin(false);
            case MULTICORE -> runMTJoin();
            default -> System.out.println("Default!");
        }
    }

    public void runMTJoin() {
        NestedLoopJoin[] joiners = new NestedLoopJoin[csvFileFormats.length];
        Thread[] threads = new Thread[csvFileFormats.length];

        for (int i = 0; i < csvFileFormats.length; i++) {
            joiners[i] = new NestedLoopJoin(
                    firstTable,
                    csvFileFormats[i].getMaterializedData(),
                    firstKey,
                    secondKey,
                    true
            );
            threads[i] = new Thread(joiners[i]);
        }

        long mtJoinStart = System.nanoTime();
        for (Thread thread : threads) {
            thread.start();
        }

        for (Thread thread : threads) {
            try {
                thread.join();
            } catch (InterruptedException e) {
                System.out.println(e.getMessage());
            }
        }

        long mtJoinTime = System.nanoTime() - mtJoinStart;
        System.out.println("Join Total Time MultiThread: " + mtJoinTime);
        int results = 0;
        for (NestedLoopJoin joiner : joiners) {
            System.out.println("Thread " + joiner.getThreadName() + " Execution Time: " + joiner.getExecutionTime());
            results += joiner.getJoinedTable().size();
        }
        System.out.println("Total results count: "+ results);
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

        } else {
            joiner.runTornadoJoin();
            IntArray results = joiner.getTornadoJoinResults();

            System.out.println("Tornado total join results: " + results.getSize());
            System.out.println("Tornado Middle: " + results.get(results.getSize() / 2));
        }
        long joinTime = System.nanoTime() - start;


        System.out.println("Total Join time: " + joinTime);
        if (!runCPU) {
            System.out.println("Total TornadoVM Data Generation time: " + joiner.getTornadoDataGenerationTime());
            System.out.println("Total TornadoVM execution time: " + joiner.getExecutionTime());
        }
    }
}