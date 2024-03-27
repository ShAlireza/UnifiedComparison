package org.fdl;

import jdk.jshell.execution.Util;
import org.apache.spark.paths.SparkPath;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.types.*;
import org.fdl.operators.RunMode;
import org.fdl.operators.filter.Filter;
import org.fdl.operators.filter.FilterRunner;
import org.fdl.operators.filter.expression.FilterExpression;
import org.fdl.operators.filter.expression.GreaterFilter;
import org.fdl.operators.hashjoin.HashJoinRunner;
import org.fdl.operators.nestedloopjoin.NestedLoopJoinRunner;
import org.fdl.operators.project.ProjectRunner;
import org.fdl.operators.scan.ScanRunner;
import org.fdl.operators.scan.csv.CSVFileFormat;
import org.fdl.operators.scanfilter.ScanFilterRunner;
import org.fdl.partitioner.Partitioner;
import scala.collection.Iterator;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;

public class Main {

    public static void partitionData(String fileName, int partitionsCount) {
        Partitioner partitioner = new Partitioner(fileName, "data/partitioned/lineitem/", partitionsCount, true);
        partitioner.run();
    }

    public static void deletePartitions(String dirPathString, String endsWith) {
        Path dirPath = Paths.get(dirPathString);
        try {
            Files.walk(dirPath)
                    .filter(path -> path.toString().endsWith(endsWith))
                    .forEach(path -> {
                        try {
                            Files.delete(path);
                        } catch (IOException e) {
                            System.out.println(e.getMessage());
                        }
                    });
        } catch (IOException e) {
            System.out.println(e.getMessage());
        }
    }

    public static void printInternalRows(InternalRow[] internalRows) {
        for (InternalRow row : internalRows) {
            System.out.println(row);
        }
    }

    public static void printInternalRows(ArrayList<InternalRow> internalRows) {
        System.out.println("Raw output rows: ");
        for (InternalRow row : internalRows) {
            System.out.println(row);
        }
    }

    public static void printInternalRows(ArrayList<InternalRow> internalRows, StructType schema) {
        System.out.println("Parsed output rows: ");
        for (InternalRow row : internalRows) {
            System.out.println(row.toSeq(schema).toList());
        }
    }

    public static void runFilter(boolean runCPU, boolean useRaw, ArrayList<InternalRow> records) {
        Float filterValue = 104700.0f;
        FilterExpression<Float> filterExpression = new GreaterFilter<>(
                0, filterValue, DataTypes.DoubleType
        );



        Filter<Float> filter = new Filter<>(
                records,
                filterExpression,
                runCPU
        );
        java.util.Iterator<InternalRow> filterResults = filter.iterator();

        long startTornado = System.nanoTime();
        int counter = 0;
        long x = System.nanoTime();
        try {
            if (useRaw) {
//                System.out.println("Raw filtering");
                filter.rawFilter();
                counter = filter.getResultCount();
            } else {
                while (filterResults.hasNext()) {
                    filterResults.next();
                    counter += 1;
                }
            }
        } catch (NoSuchElementException e) {
            System.out.println();
        }

        long y = System.nanoTime();
        long endTornado = System.nanoTime();
        if (!runCPU) {
            filter.printTornadoDataGenerationTime();
        }
        filter.printExecutionTime();
        System.out.println("Filter result extraction time: " + (y - x));
        System.out.println("Filter Total Time: " + (endTornado - startTornado));
        System.out.println("Filter Result: ");
        System.out.println(counter);
    }

    public static void runFilterMT(CSVFileFormat[] csvFileFormats) {
        Float filterValue = 104700.0f;
        FilterExpression<Float> filterExpression = new GreaterFilter<>(
                0, filterValue, DataTypes.DoubleType
        );

        FilterRunner<Float> filterRunner = new FilterRunner<>(
                csvFileFormats,
                filterExpression
        );
        Filter<Float>[] filters = filterRunner.run();

        int mtCount = 0;
        for (Filter<Float> f : filters) {
            mtCount += f.getResultCount();
        }

        System.out.println("Result MultiThread: ");
        System.out.println(mtCount);
    }

    public static Schema readSchema(String tableName) {
        return new Schema("configs/" + tableName + "Config.yaml");
    }
    public static ArrayList<InternalRow> materializeData(String tableName) {
        Schema lineitemSchema = readSchema(tableName);
        StructType outputSchema = lineitemSchema.getOutputSchema();

        StructType inputSchema = lineitemSchema.getInputSchema();
        StructType requiredSchema = lineitemSchema.getProjectedSchema();

        SparkPath path = SparkPath.fromPathString("data/" + tableName + ".tbl");
        PartitionedFile partitionedFile = new PartitionedFile(
                null,
                path,
                0L,
                new File(path.toString()).length(),
                null,
                0L,
                0L,
                null
        );


        CSVFileFormat file = new CSVFileFormat(
                partitionedFile,
                inputSchema,
                requiredSchema
        );

        long startMaterialization = System.nanoTime();
        file.run();
        long endMaterialization = System.nanoTime();

        System.out.println("Data Materialization Time: " + (endMaterialization - startMaterialization));

        return file.getMaterializedData();
    }

    public static Iterator<InternalRow> readData(String tableName) {
        Schema lineitemSchema = readSchema(tableName);
        StructType outputSchema = lineitemSchema.getOutputSchema();

        StructType inputSchema = lineitemSchema.getInputSchema();
        StructType requiredSchema = lineitemSchema.getProjectedSchema();

        SparkPath path = SparkPath.fromPathString("data/" + tableName + ".tbl");
        PartitionedFile partitionedFile = new PartitionedFile(
                null,
                path,
                0L,
                new File(path.toString()).length(),
                null,
                0L,
                0L,
                null
        );


        CSVFileFormat file = new CSVFileFormat(
                partitionedFile,
                inputSchema,
                requiredSchema
        );

        return file.buildReader();
    }

    public static CSVFileFormat[] materializeDataMT(String tableName) {
        long startMaterializationMT = System.nanoTime();
        Schema lineitemSchema = readSchema(tableName);
        StructType outputSchema = lineitemSchema.getOutputSchema();

        StructType inputSchema = lineitemSchema.getInputSchema();
        StructType requiredSchema = lineitemSchema.getProjectedSchema();

        ScanRunner scanPartitions = new ScanRunner(
                "data/partitioned/" + tableName,
                inputSchema,
                requiredSchema
        );

        CSVFileFormat[] csvFileFormats = scanPartitions.readCSVPartitions();
        long endMaterializationMT = System.nanoTime();

        System.out.println("Data Materialization Time MultiThread: " + (endMaterializationMT - startMaterializationMT));

        return csvFileFormats;
    }

    public static void scanFilter(String tableName) {
        Schema lineitemSchema = new Schema("configs/" + tableName + "Config.yaml");
        StructType outputSchema = lineitemSchema.getOutputSchema();

        StructType inputSchema = lineitemSchema.getInputSchema();
        StructType requiredSchema = lineitemSchema.getProjectedSchema();

        Float filterValue = 104700.0f;
        FilterExpression<Float> filterExpression = new GreaterFilter<>(
                0, filterValue, DataTypes.DoubleType
        );

        ScanFilterRunner scanFilterRunner = new ScanFilterRunner(
                "data/partitioned/" + tableName,
                inputSchema,
                requiredSchema,
                filterExpression
        );

        scanFilterRunner.run();
    }


    public static void main(String[] args) throws Exception {
        boolean runCPU = Boolean.parseBoolean(args[0]);
        String tableName = args[1];

        ArrayList<InternalRow> lineitemRecords = materializeData(tableName);
        CSVFileFormat[] csvFileFormats = materializeDataMT(tableName);
        ArrayList<InternalRow> supplierRecords = materializeData("supplier");
        NestedLoopJoinRunner nestedLoopJoinRunner = new NestedLoopJoinRunner(
                supplierRecords,
                lineitemRecords,
                csvFileFormats,
                0,
                1

        );

        StructType schema = readSchema(tableName).getProjectedSchema();

        long start = System.nanoTime();
        byte[] tableInBytes = Utils.mergeByteArrays(Utils.rowsToByteArray(lineitemRecords, schema));
        long byteGenTime = System.nanoTime() - start;
        int rowSize = Utils.getRowSize(lineitemRecords.get(0), schema);

//        ScanRunner scanRunner = new ScanRunner(csvFileFormats, lineitemRecords, tableInBytes, rowSize);

        ProjectRunner projectRunner = new ProjectRunner(
                lineitemRecords,
                tableInBytes,
                rowSize,
                4,
                8
                );
        System.out.println("Total Byte Generation Time: " + byteGenTime);
        System.out.println("Row Size: " + rowSize);
        System.out.println("Table Size in Bytes: " + tableInBytes.length);
        System.out.println("First row: " + lineitemRecords.get(0).getInt(0));

        if (runCPU) {
//            nestedLoopJoinRunner.run(RunMode.MULTICORE);
//            nestedLoopJoinRunner.run(RunMode.MULTICORE);
//            nestedLoopJoinRunner.run(RunMode.MULTICORE);
//            nestedLoopJoinRunner.run(RunMode.MULTICORE);
//            nestedLoopJoinRunner.run(RunMode.MULTICORE);
            projectRunner.run(RunMode.MULTICORE);
        } else {
//            nestedLoopJoinRunner.run(RunMode.DEVICE);
            projectRunner.run(RunMode.DEVICE);
        }
//        HashJoinRunner hashJoinRunner = new HashJoinRunner(supplierRecords, lineitemRecords);
//        hashJoinRunner.run();

//        System.out.println("Main run: ");
//        runFilter(runCPU, false, lineitemRecords);

//        scanFilter(tableName);

//        CSVFileFormat[] csvFileFormats = materializeDataMT(tableName);

//        System.out.println("Warmup: ");
//        runFilterMT(csvFileFormats);
//        runFilterMT(csvFileFormats);
//        runFilterMT(csvFileFormats);
//        runFilterMT(csvFileFormats);
//        runFilterMT(csvFileFormats);
//        System.out.println("Main run: ");
//        runFilterMT(csvFileFormats);

//        Runner runner = new Runner("src/main/java/org/fdl/classes");
//        ArrayList<InternalRow> results = runner.run(inputs);
//
//        printInternalRows(results);
//        printInternalRows(results, outputSchema);

////        QueryPlan plan = new QueryPlan("src/main/java/org/fdl/classes", 2, "queryPlan.yaml", "query3");
////        System.out.println(plan);

    }
}