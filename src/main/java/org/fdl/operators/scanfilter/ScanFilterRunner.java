package org.fdl.operators.scanfilter;

import org.apache.spark.paths.SparkPath;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.types.StructType;
import org.fdl.operators.filter.FilterRunner;
import org.fdl.operators.filter.expression.FilterExpression;
import org.fdl.operators.scan.csv.CSVFileFormat;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;

public class ScanFilterRunner<T extends Comparable<T>> {
    final private int partitionsCount;
    private final ArrayList<Path> partitionFiles;
    final private StructType dataSchema;
    final private StructType requiredSchema;

    final private FilterExpression<T> filterExpression;

    public ScanFilterRunner(String partitionsDirectory, StructType dataSchema, StructType requiredSchema,
                            FilterExpression<T> filterExpression) {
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
        this.filterExpression = filterExpression;
    }

    public void run() {
        int randomDataSize = 60_000_000;

        Thread[] threads = new Thread[this.partitionsCount];
        ScanFilter[] scanFilters = new ScanFilter[this.partitionsCount];

        for (int i = 0; i < this.partitionsCount; i++) {
            ScanFilter<T> scanFilter = new ScanFilter<>(
                    this.partitionFiles.get(i),
                    dataSchema,
                    requiredSchema,
                    filterExpression,
                    randomDataSize / partitionsCount
            );
           threads[i] = new Thread(scanFilter);
           scanFilters[i] = scanFilter;
        }

        long start = System.nanoTime();
        for (int i = 0; i < this.partitionsCount; i++) {
            threads[i].start();
        }

        for (int i = 0; i < this.partitionsCount; i++) {
            try {
                threads[i].join();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
        long totalTime = System.nanoTime() - start;

        for (int i = 0; i < this.partitionsCount; i++) {
            System.out.println(scanFilters[i]);
        }
        System.out.println("Total filter time: " + totalTime);
    }
}
