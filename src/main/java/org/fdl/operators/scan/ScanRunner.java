package org.fdl.operators.scan;

import org.apache.spark.paths.SparkPath;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.types.StructType;
import org.fdl.operators.scan.csv.CSVFileFormat;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

public class ScanRunner {
    final private int partitionsCount;
    private final ArrayList<Path> partitionFiles;
    final private StructType dataSchema;
    final private StructType requiredSchema;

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

    public CSVFileFormat[] readCSVPartitions(ExecutorService threadPool) {
        CSVFileFormat[] csvFileFormats = new CSVFileFormat[this.partitionsCount];
        Thread[] threads = new Thread[this.partitionsCount];
        Future[] futures = new Future[this.partitionsCount];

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
//            threads[i] = new Thread(csvFileFormats[i]);
//            threads[i].start();
            futures[i] = threadPool.submit(csvFileFormats[i]);
        }

        for (Future future : futures) {
            try {
                future.get();
            } catch (ExecutionException | InterruptedException e) {
                System.out.println(e.getMessage());
            }
        }

        return csvFileFormats;
    }
}
