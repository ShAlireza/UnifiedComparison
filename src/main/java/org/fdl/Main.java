package org.fdl;

import org.apache.spark.paths.SparkPath;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.types.*;
import org.fdl.operators.filter.Filter;
import org.fdl.operators.filter.FilterRunner;
import org.fdl.operators.filter.expression.FilterExpression;
import org.fdl.operators.filter.expression.GreaterFilter;
import org.fdl.operators.scan.ScanRunner;
import org.fdl.operators.scan.csv.CSVFileFormat;
import org.fdl.partitioner.Partitioner;
import scala.collection.Iterator;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.function.Consumer;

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


    public static void main(String[] args) throws Exception {
////        CSVReader reader = new CSVReader("fdl");
////        List<CSVRecord> lineitemRecords = reader.readCSVRecords("lineitem2-c5.tbl");
//        System.out.println(lineitemRecords);
//        List<CSVRecord> supplierRecords = reader.readCSVRecords("supplier.tbl");
//        List<CSVRecord> nationRecords = reader.readCSVRecords("nation.tbl");
//        List<CSVRecord> ordersRecords = reader.readCSVRecords("orders.tbl");
//
//
        String tableName = args[1];
//        partitionData("lineitem.tbl", Runtime.getRuntime().availableProcessors());

        Schema lineitemSchema = new Schema("configs/" + tableName + "Config.yaml");
////        InternalRow[] lineitemInternalRows = lineitemSchema.generateInternalRows(lineitemRecords);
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

        Iterator<InternalRow> recordsIterator =  file.buildReader();

        ArrayList<InternalRow> records = new ArrayList<>();

        long startMaterialization = System.nanoTime();
        while (recordsIterator.hasNext()) {
            InternalRow row = recordsIterator.next();
            records.add(row.copy());
        }
        long endMaterialization = System.nanoTime();

        long startMaterializationMT = System.nanoTime();
        ScanRunner scanPartitions = new ScanRunner(
                "data/partitioned/" + tableName,
                inputSchema,
                requiredSchema
        );

        CSVFileFormat[] csvFileFormats = scanPartitions.readCSVPartitions();
        long endMaterializationMT = System.nanoTime();


        Float filterValue = 104700.0f;
        FilterExpression<Float> filterExpression = new GreaterFilter<>(
                0, filterValue, DataTypes.DoubleType
        );

        boolean runCPU = false;
        if (args.length > 0) {
            String argValue = args[0];

            runCPU = Boolean.parseBoolean(argValue);
        }

        long startTornado = System.nanoTime();


        Filter<Float> filter = new Filter<>(
                records,
                filterExpression,
                runCPU
        );

        java.util.Iterator<InternalRow> filterResults = filter.iterator();

        int counter = 0;
        try {
            while (filterResults.hasNext()) {
                filterResults.next();
                counter += 1;
            }
        } catch (NoSuchElementException e) {
            System.out.println();
        }


        filter = new Filter<>(
                records,
                filterExpression,
                runCPU
        );

        filterResults = filter.iterator();

        counter = 0;
        long x = System.nanoTime();
        try {
            while (filterResults.hasNext()) {
                filterResults.next();
                counter += 1;
            }
        } catch (NoSuchElementException e) {
            System.out.println();
        }

        long y = System.nanoTime();
        long endTornado = System.nanoTime();
        filter.printTornadoDataGenerationTime();
        filter.printExecutionTime();


        FilterRunner<Float> filterRunner = new FilterRunner<>(
                csvFileFormats,
                filterExpression
        );
        Filter<Float>[] filters = filterRunner.run();

//        FilterRunner<Double> filterRunner2 = new FilterRunner<>(
//                csvFileFormats,
//                filterExpression
//        );
//        Filter<Double>[] filters2 = filterRunner2.run();
//
//        filters = filterRunner.run();

//        for (int i = 0; i < 1000; i++) {
//            FilterRunner<Float> filterRunner2 = new FilterRunner<>(
//                    csvFileFormats,
//                    filterExpression
//            );
//
//            filters = filterRunner2.run();
//        }

//        filters = filterRunner.run();

        int mtCount = 0;
        for (Filter<Float> f : filters) {
            mtCount += f.getResultCount();
        }

        System.out.println("Data Materialization Time: " + (endMaterialization - startMaterialization));
        System.out.println("Data Materialization Time MultiThread: " + (endMaterializationMT - startMaterializationMT));
        System.out.println("Filter result extraction time: " + (y - x));
        System.out.println("Filter Total Time: " + (endTornado - startTornado));
        System.out.println("Result: ");
        System.out.println(counter);
        System.out.println("Result MultiThread: ");
        System.out.println(mtCount);

//        deletePartitions("data/partitioned/lineitem/", ".partition");

//
//        Schema supplierSchema = new Schema("supplierConfig.yaml");
//        InternalRow[] supplierInternalRows = supplierSchema.generateInternalRows(lineitemRecords);
//
//        Schema nationSchema = new Schema("nationConfig.yaml");
//        InternalRow[] nationInternalRows = nationSchema.generateInternalRows(lineitemRecords);
//
//        Schema ordersSchema = new Schema("ordersConfig.yaml");
//        InternalRow[] ordersInternalRows = ordersSchema.generateInternalRows(lineitemRecords);
//
////        Iterator<InternalRow> linitems = JavaConverters.asScalaIteratorConverter(Arrays.asList(lineitemInternalRows).iterator()).asScala();
//        Iterator<InternalRow> supplier = JavaConverters.asScalaIteratorConverter(Arrays.asList(supplierInternalRows).iterator()).asScala();
//        Iterator<InternalRow> nation = JavaConverters.asScalaIteratorConverter(Arrays.asList(nationInternalRows).iterator()).asScala();
//        Iterator<InternalRow> orders = JavaConverters.asScalaIteratorConverter(Arrays.asList(ordersInternalRows).iterator()).asScala();
        Iterator<InternalRow>[] inputs = new Iterator[] {
                recordsIterator
        };
////                linitems,
//                supplier,
//                nation,
//                orders
////        };
//
//        Runner runner = new Runner("src/main/java/org/fdl/classes");
//        ArrayList<InternalRow> results = runner.run(inputs);
//
//        printInternalRows(results);
//        printInternalRows(results, outputSchema);

////        QueryPlan plan = new QueryPlan("src/main/java/org/fdl/classes", 2, "queryPlan.yaml", "query3");
////        System.out.println(plan);

    }
}