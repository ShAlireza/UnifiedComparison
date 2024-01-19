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
import scala.collection.Iterator;

import java.io.File;
import java.util.*;
import java.util.concurrent.*;

public class Main {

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
//        ExecutorService threadPool = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
        ThreadFactory defaultFactory = Executors.defaultThreadFactory();

//        ExecutorService pool = new ThreadPoolExecutor(
//                Runtime.getRuntime().availableProcessors(),
//                Runtime.getRuntime().availableProcessors(),
//                100,
//                TimeUnit.SECONDS,
//                new ArrayBlockingQueue<>(2),
//                defaultFactory);
        ExecutorService pool = new ForkJoinPool();
//        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
//        for (int i = 0; i < Runtime.getRuntime().availableProcessors(); i++) {
//            pool.execute(() -> {
//                System.out.println("Creating worker");
//            });
//        }
//        System.out.println("Before wait");
//        pool.awaitTermination(1, TimeUnit.SECONDS);
//        System.out.println("after wait");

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

        CSVFileFormat[] csvFileFormats = scanPartitions.readCSVPartitions(pool);
        long endMaterializationMT = System.nanoTime();

        pool.shutdown();
        while (!pool.isTerminated()) {}

//        pool = new ThreadPoolExecutor(
//                Runtime.getRuntime().availableProcessors(),
//                Runtime.getRuntime().availableProcessors(),
//                100,
//                TimeUnit.SECONDS,
//                new ArrayBlockingQueue<>(2),
//                defaultFactory);

        pool = new ForkJoinPool();
        
        Double filterValue = 104700.0;
        FilterExpression<Double> filterExpression = new GreaterFilter<>(
                0, filterValue, DataTypes.DoubleType
        );

        boolean runCPU = false;
        if (args.length > 0) {
            String argValue = args[0];

            runCPU = Boolean.parseBoolean(argValue);
        }

        long startTornado = System.nanoTime();

        Filter<Double> filter = new Filter<>(
                records,
                filterExpression,
                runCPU
        );

        java.util.Iterator<InternalRow> filterResults = filter.iterator();

        int counter = 0;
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


        FilterRunner<Double> filterRunner = new FilterRunner<>(
                csvFileFormats,
                filterExpression
        );

        long mtFilterStart = System.nanoTime();
        Filter<Double>[] filters = filterRunner.run(pool);
//        filters = filterRunner.run(threadPool);
//        filters = filterRunner.run(threadPool);

        int mtCount = 0;
        for (Filter<Double> f : filters) {
            mtCount += f.getResultCount();
        }
        long mtFilterEnd = System.nanoTime();

        System.out.println("Data Materialization Time: " + (endMaterialization - startMaterialization));
        System.out.println("Data Materialization Time MultiThread: " + (endMaterializationMT - startMaterializationMT));
        System.out.println("Filter result extraction time: " + (y - x));
        System.out.println("Filter Total Time: " + (endTornado - startTornado));
        System.out.println("Filter Total Time MultiThread: " + (mtFilterEnd - mtFilterStart));
        System.out.println("Result: ");
        System.out.println(counter);
        System.out.println("Result MultiThread: ");
        System.out.println(mtCount);

        pool.shutdown();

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