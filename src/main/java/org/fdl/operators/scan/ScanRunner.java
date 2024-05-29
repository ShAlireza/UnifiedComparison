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

    public ScanRunner(List<InternalRow> rows) {
        this.rows = rows;
    }

    public void run(boolean runCPU) {
        Scan scanner = new Scan(rows, runCPU);
        long start = System.nanoTime();
        scanner.run();
        long scanTime = System.nanoTime() - start;

        System.out.println("Total Scan time: " + scanTime);
        System.out.println("Total TornadoVM Data Generation time: " + scanner.getTornadoDataGenerationTime());
        System.out.println("Total TornadoVM execution time: " + scanner.getExecutionTime());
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
