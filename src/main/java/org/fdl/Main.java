package org.fdl;

import org.apache.spark.paths.SparkPath;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.types.*;
import org.fdl.operators.aggregation.AggregationRunner;
import org.fdl.operators.filter.FilterRunner;
import org.fdl.operators.filter.expression.FilterExpression;
import org.fdl.operators.filter.expression.GreaterFilter;
import org.fdl.operators.groupby.GroupByRunner;
import org.fdl.operators.nestedloopjoin.NestedLoopJoinRunner;
import org.fdl.operators.project.ProjectRunner;
import org.fdl.operators.scan.ScanRunner;
import org.fdl.operators.scan.csv.CSVFileFormat;
import org.fdl.operators.scanfilter.ScanFilterRunner;
import org.fdl.operators.sort.SortRunner;
import org.fdl.operators.sortmergejoin.SortMergeJoinRunner;
import org.fdl.partitioner.Partitioner;


import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;

//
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

//    public static void runFilter(boolean runCPU, boolean useRaw, ArrayList<InternalRow> records) {
//        Float filterValue = 104700.0f;
//        FilterExpression<Float> filterExpression = new GreaterFilter<>(
//                0, filterValue, DataTypes.DoubleType
//        );
//
//
//        Filter<Float> filter = new Filter<>(
//                records,
//                filterExpression,
//                runCPU
//        );
//        java.util.Iterator<InternalRow> filterResults = filter.iterator();
//
//        long startTornado = System.nanoTime();
//        int counter = 0;
//        long x = System.nanoTime();
//        try {
//            if (useRaw) {
////                System.out.println("Raw filtering");
//                filter.rawFilter();
//                counter = filter.getResultCount();
//            } else {
//                while (filterResults.hasNext()) {
//                    filterResults.next();
//                    counter += 1;
//                }
//            }
//        } catch (NoSuchElementException e) {
//            System.out.println();
//        }
//
//        long y = System.nanoTime();
//        long endTornado = System.nanoTime();
//        if (!runCPU) {
//            filter.printTornadoDataGenerationTime();
//        }
//        filter.printExecutionTime();
//        System.out.println("Filter result extraction time: " + (y - x));
//        System.out.println("Filter Total Time: " + (endTornado - startTornado));
//        System.out.println("Filter Result: ");
//        System.out.println(counter);
//    }

//    public static void runFilterMT(CSVFileFormat[] csvFileFormats) {
//        Float filterValue = 104700.0f;
//        FilterExpression<Float> filterExpression = new GreaterFilter<>(
//                0, filterValue, DataTypes.DoubleType
//        );

//        FilterRunner<Float> filterRunner = new FilterRunner<>(
//                csvFileFormats,
//                filterExpression
//        );
//        Filter<Float>[] filters = filterRunner.run();

//        int mtCount = 0;
//        for (Filter<Float> f : filters) {
//            mtCount += f.getResultCount();
//        }

//        System.out.println("Result MultiThread: ");
//        System.out.println(mtCount);
//    }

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

    public static scala.collection.Iterator<InternalRow> readData(String tableName) {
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

    public static void runScanOperator(List<InternalRow> rows, boolean runCPU) {
        ScanRunner scanRunner = new ScanRunner(
                rows
        );

        scanRunner.run(runCPU);
    }

    public static void runFilterOperator(List<InternalRow> rows, boolean runCPU) {
        FilterRunner filterRunner = new FilterRunner(
                rows,
                1
        );

        filterRunner.run(runCPU);
    }

    public static void runProjectOperator(List<InternalRow> rows, StructType schema, int projectStartIndex,
                                          int projectSize, boolean runCPU) {
        ProjectRunner projectRunner = new ProjectRunner(
                rows,
                schema,
                Utils.getRowSize(rows.get(0), schema),
                projectStartIndex,
                projectSize
        );

        projectRunner.run(runCPU);
    }

    public static void runSortOperator(List<InternalRow> rows, StructType schema, boolean runCPU) {
        SortRunner sortRunner = new SortRunner(
                rows,
                schema
        );

        sortRunner.run(runCPU);
    }

    public static void runGroupByOperator(List<InternalRow> rows, int key, boolean runCPU) {
        GroupByRunner groupByRunner = new GroupByRunner(
                rows,
                key
        );

        groupByRunner.run(runCPU);
    }

    public static void runAggregationOperator(List<InternalRow> rows, int key, boolean runCPU) {
        AggregationRunner aggregationRunner = new AggregationRunner(
                rows,
                key
        );

        aggregationRunner.run(runCPU);
    }

    public static void runNestedLoopJoinOperator(List<InternalRow> firstTable, List<InternalRow> secondTable,
                                                 int firstKey, int secondKey, boolean runCPU) {
        NestedLoopJoinRunner nestedLoopJoinRunner = new NestedLoopJoinRunner(
                firstTable,
                secondTable,
                firstKey,
                secondKey
        );

        nestedLoopJoinRunner.run(runCPU);

    }

    public static void runSortMergeJoinOperator(List<InternalRow> firstTable, List<InternalRow> secondTable,
                                                int firstKey, int secondKey, boolean runCPU) {
        SortMergeJoinRunner sortMergeJoinRunner = new SortMergeJoinRunner(
                firstTable,
                secondTable,
                firstKey,
                secondKey
        );

        sortMergeJoinRunner.run(runCPU);
    }

    public static void main(String[] args) throws Exception {
        boolean runCPU = Boolean.parseBoolean(args[0]);
        String tableName = args[1];

        ArrayList<InternalRow> lineitemRecords = materializeData("lineitem");
        StructType lineitemSchema = readSchema(tableName).getProjectedSchema();
//        List<UnsafeRow> lineitemUnsafeRows = Utils.toUnsafeRows(lineitemRecords, lineitemSchema);

        ArrayList<InternalRow> supplierRecords = materializeData("supplier");
        StructType supplierSchema = readSchema("supplier").getProjectedSchema();
//        List<UnsafeRow> supplierUnsafeRows = Utils.toUnsafeRows(supplierRecords, supplierSchema);

//        SortRunner sortRunner = new SortRunner(lineitemUnsafeRows, schema);
//        SortMergeJoinRunner sortMergeJoinRunner = new SortMergeJoinRunner(
//                supplierUnsafeRows, lineitemUnsafeRows, 0, 1
//        );

//        AggregationRunner aggregationRunner = new AggregationRunner(
//                lineitemRecords,
//                0
//        );

//        HashmapRunner hashmapRunner = new HashmapRunner(
//                supplierRecords,
//                supplierSchema,
//                100000,
//                0
//        );

//        HashJoinRunner hashJoinRunner = new HashJoinRunner(
//                supplierRecords,
//                lineitemRecords,
//                supplierSchema,
//                lineitemSchema,
//                0,
//                1,
//                100000
//        );
//        long start = System.nanoTime();
//        byte[] tableInBytes = Utils.mergeByteArrays(Utils.rowsToByteArray(lineitemRecords, schema));
//        long byteGenTime = System.nanoTime() - start;
//        int rowSize = Utils.getRowSize(lineitemRecords.get(0), schema);


//        ProjectRunner projectRunner = new ProjectRunner(
//                lineitemRecords,
//                tableInBytes,
//                rowSize,
//                4,
//                8
//                );
//        System.out.println("Total Byte Generation Time: " + byteGenTime);
//        System.out.println("Row Size: " + rowSize);
//        System.out.println("Table Size in Bytes: " + tableInBytes.length);

        if (runCPU) {
//            projectRunner.run(RunMode.MULTICORE);
//            sortRunner.run(RunMode.MULTICORE);
//            sortMergeJoinRunner.run(RunMode.MULTICORE);
//            aggregationRunner.run(RunMode.MULTICORE);
//            hashmapRunner.run(RunMode.MULTICORE);
//            hashJoinRunner.run(RunMode.MULTICORE);
        } else {
//            projectRunner.run(RunMode.DEVICE);
//            sortRunner.run(RunMode.DEVICE);
//            sortMergeJoinRunner.run(RunMode.DEVICE);
//            aggregationRunner.run(RunMode.DEVICE);
//            hashmapRunner.run(RunMode.DEVICE);
//            hashJoinRunner.run(RunMode.DEVICE);
        }

//        runScanOperator(lineitemRecords, runCPU);
//        runFilterOperator(lineitemRecords, runCPU);
//        runProjectOperator(lineitemRecords, lineitemSchema, 4, 4, runCPU);
//        runSortOperator(lineitemRecords, lineitemSchema, runCPU);
//        runGroupByOperator(lineitemRecords, 1, runCPU);
//        runAggregationOperator(lineitemRecords, 1, runCPU);

//        runNestedLoopJoinOperator(lineitemRecords, supplierRecords, 1, 0, runCPU);
        System.out.println("runCPU before calling sort merge join: " +  runCPU);
//        runSortMergeJoinOperator(lineitemRecords, supplierRecords, 1, 0, runCPU);
        runSortMergeJoinOperator(supplierRecords, lineitemRecords, 0, 1, runCPU);
    }
}