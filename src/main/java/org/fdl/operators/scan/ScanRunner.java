package org.fdl.operators.scan;

import org.apache.spark.paths.SparkPath;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.types.StructType;
import org.fdl.operators.RunMode;
import org.fdl.operators.nestedloopjoin.NestedLoopJoin;
import org.fdl.operators.scan.csv.CSVFileFormat;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

public class ScanRunner {
    private int partitionsCount;
    private ArrayList<Path> partitionFiles;
    private StructType dataSchema;
    private StructType requiredSchema;
    private CSVFileFormat[] csvFileFormats;
    private List<InternalRow> rows;
    private byte[] tableInBytes;
    private int rowSize;

    public ScanRunner(String partitionsDirectory, StructType dataSchema, StructType requiredSchema) {
        this.partitionFiles = new ArrayList<>();
        try {
            Files.walk(Paths.get(partitionsDirectory))
                    .filter(Files::isRegularFile)
                    .forEach(this.partitionFiles::add);
        } catch (IOException e) {
            System.out.println(e.getMessage());
        }
        this.partitionsCount = this.partitionFiles.size();

        this.dataSchema = dataSchema;
        this.requiredSchema = requiredSchema;
    }

    public ScanRunner(CSVFileFormat[] csvFileFormats, List<InternalRow> rows, byte[] tableInBytes, int rowSize) {
        this.csvFileFormats = csvFileFormats;
        this.rows = rows;
        this.tableInBytes = tableInBytes;
        this.rowSize = rowSize;
    }

    public void run(RunMode runMode) {
        switch (runMode) {
            case SINGLECORE -> runScan(true);
            case TORNADO -> runScan(false);
            case MULTICORE -> runMTScan();
            default -> System.out.println("Default!");
        }
    }

    public void runScan(boolean runCPU) {
        Scan scanner = new Scan(rows, tableInBytes, rowSize, runCPU);
        long start = System.nanoTime();
        if (runCPU) {
            scanner.run();
        } else {
            scanner.runTornado();
        }
        long scanTime = System.nanoTime() - start;


        System.out.println("Total Scan time: " + scanTime);
        if (!runCPU) {
            System.out.println("Total TornadoVM Data Generation time: " + scanner.getTornadoDataGenerationTime());
            System.out.println("Total TornadoVM execution time: " + scanner.getExecutionTime());
        }
    }

    public void runMTScan() {
        Scan[] scanners = new Scan[csvFileFormats.length];
        Thread[] threads = new Thread[csvFileFormats.length];

        for (int i = 0; i < csvFileFormats.length; i++) {
            scanners[i] = new Scan(
                    csvFileFormats[i].getMaterializedData(),
                    tableInBytes,
                    rowSize,
                    true
            );
            threads[i] = new Thread(scanners[i]);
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

        long mtScanTime = System.nanoTime() - mtJoinStart;
        System.out.println("Scan Total Time MultiThread: " + mtScanTime);
        for (Scan scanner : scanners) {
            System.out.println("Thread " + scanner.getThreadName() + " Execution Time: " + scanner.getExecutionTime());
        }
    }

    public CSVFileFormat[] readCSVPartitions() {
        CSVFileFormat[] csvFileFormats = new CSVFileFormat[this.partitionsCount];
        Thread[] threads = new Thread[this.partitionsCount];

        for (int i = 0; i < this.partitionsCount; i++) {
            Path path = this.partitionFiles.get(i);

            PartitionedFile partitionedFile = new PartitionedFile(
                    null,
                    SparkPath.fromPathString(path.toString()),
                    0L,
                    new File(path.toString()).length(),
                    null,
                    0L,
                    0L,
                    null
            );

            csvFileFormats[i] = new CSVFileFormat(
                    partitionedFile,
                    this.dataSchema,
                    this.requiredSchema
            );
            threads[i] = new Thread(csvFileFormats[i]);
            threads[i].start();
        }

        for (Thread thread : threads) {
            try {
                thread.join();
            } catch (InterruptedException e) {
                System.out.println(e.getMessage());
            }
        }

        return csvFileFormats;
    }

}
