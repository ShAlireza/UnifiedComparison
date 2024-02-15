package org.fdl.operators.scanfilter;

import org.apache.spark.paths.SparkPath;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.types.StructType;
import org.fdl.operators.filter.Filter;
import org.fdl.operators.filter.expression.FilterExpression;
import org.fdl.operators.scan.csv.CSVFileFormat;
import scala.collection.Iterator;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

public class ScanFilter<T extends Comparable<T>> implements Runnable {

    private Path partitionFilePath;
    private StructType dataSchema;
    private StructType requiredSchema;
    private FilterExpression<T> filterExpression;
    private long materializationTime;
    private long filterTime;
    private int result;
    private String threadName;

    public ScanFilter(Path partitionFilePath, StructType dataSchema, StructType requiredSchema,
                      FilterExpression<T> filterExpression) {
        this.partitionFilePath = partitionFilePath;
        this.dataSchema = dataSchema;
        this.requiredSchema = requiredSchema;
        this.filterExpression = filterExpression;
    }

    @Override
    public void run() {
        threadName = Thread.currentThread().getName();

        float[] column = getColum();

//        Filter<T> filter = new Filter<>(materializedData, filterExpression, true);

        long startFilter = System.nanoTime();
//        filter.rawFilter();
//        result = filter.getResultCount();
        rawFilter(column);
        filterTime = System.nanoTime() - startFilter;

//        System.out.println(Thread.currentThread().getName() + " ==> Data materialization time: " + materializationTime);
//        System.out.println(Thread.currentThread().getName() + " ==> Filter time: " + filterTime);
//        System.out.println(Thread.currentThread().getName() + " ==> Result : " + result);

    }
    public void rawFilter(float[] inputs) {
        int count = 0;
        for (float value : inputs) {
            if (value > 104700) {
                count++;
            }
        }
        this.result = count;
    }

    public void rawFilter(List<InternalRow> inputs) {
        int count = 0;
        for (InternalRow row : inputs) {
            float value = row.getFloat(0);
            if (value > 104700) {
                count++;
            }
        }
        this.result = count;
    }

    public float[] getColum() {
        ArrayList<InternalRow> materializedData = new ArrayList<>();

        PartitionedFile partitionedFile = new PartitionedFile(
                null,
                SparkPath.fromPathString(partitionFilePath.toString()),
                0L,
                new File(partitionFilePath.toString()).length(),
                null,
                0L,
                0L,
                null
        );

        CSVFileFormat csvFileFormat = new CSVFileFormat(
                partitionedFile,
                dataSchema,
                requiredSchema
        );

        Iterator<InternalRow> recordsIterator = csvFileFormat.buildReader();
        long startMaterialization = System.nanoTime();
        while (recordsIterator.hasNext()) {
            InternalRow row = recordsIterator.next();
            materializedData.add(row.copy());
        }

        float[] column = new float[materializedData.size()];
        for (int i = 0; i < materializedData.size(); i++) {
            column[i] = materializedData.get(i).getFloat(0);
        }

        materializationTime = System.nanoTime() - startMaterialization;

        return column;
    }

    public String getThreadName() {
        return threadName;
    }

    public long getMaterializationTime() {
        return materializationTime;
    }

    public long getFilterTime() {
        return filterTime;
    }

    public int getResult() {
        return result;
    }

    @Override
    public String toString() {
        return "ScanFilter{" + "\n" +
                "partitionFilePath=" + partitionFilePath + "\n" +
                ", materializationTime=" + materializationTime + "\n" +
                ", filterTime=" + filterTime + "\n" +
                ", result=" + result + "\n" +
                ", threadName='" + threadName + '\'' + "\n" +
                '}';
    }
}
