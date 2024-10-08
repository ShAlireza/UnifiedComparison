package org.fdl;

import org.apache.commons.io.FileUtils;
import org.apache.spark.paths.SparkPath;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.types.*;
import org.apache.spark.unsafe.types.UTF8String;
import org.fdl.operators.aggregation.AggregationRunner;
import org.fdl.operators.compute.ComputeRunner;
import org.fdl.operators.filter.FilterRunner;
import org.fdl.operators.filter.expression.FilterExpression;
import org.fdl.operators.filter.expression.GreaterFilter;
import org.fdl.operators.groupby.GroupByRunner;
import org.fdl.operators.hashjoin.HashJoinRunner;
import org.fdl.operators.memory.MemoryRunner;
import org.fdl.operators.nestedloopjoin.NestedLoopJoinRunner;
import org.fdl.operators.project.ProjectRunner;
import org.fdl.operators.scan.ScanRunner;
import org.fdl.operators.scan.csv.CSVFileFormat;
import org.fdl.operators.scanfilter.ScanFilterRunner;
import org.fdl.operators.sort.SortRunner;
import org.fdl.operators.sortmergejoin.SortMergeJoinRunner;
import org.fdl.operators.spja.SPJARunner;
import org.yaml.snakeyaml.Yaml;


import java.io.*;
import java.util.*;

//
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

    public static Schema readSchema(String tableName, String operatorName) {
        return new Schema("configs/" + operatorName + "/" + tableName + "Config.yaml");
    }

    public static ArrayList<InternalRow> materializeData(String tableName, String operatorName) {
        Schema lineitemSchema = readSchema(tableName, operatorName);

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

    public static void runFilterOperator(List<InternalRow> rows, int key, boolean runCPU) {
        FilterRunner filterRunner = new FilterRunner(
                rows,
                key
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

    public static void runSortOperator(List<InternalRow> rows, StructType schema, int key, boolean runCPU) {
        SortRunner sortRunner = new SortRunner(
                rows,
                schema,
                key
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

    public static void runHashJoinOperator(List<InternalRow> firstTable, List<InternalRow> secondTable,
                                           StructType firstTableSchema, StructType secondTableSchema,
                                           int firstTableKey, int secondTableKey, int hashmapCapacity, boolean runCPU) {
        HashJoinRunner hashJoinRunner = new HashJoinRunner(
                firstTable,
                secondTable,
                firstTableSchema,
                secondTableSchema,
                firstTableKey,
                secondTableKey,
                hashmapCapacity
        );

        hashJoinRunner.run(runCPU);
    }

    public static void runSPJAQuery(List<InternalRow> customer, List<InternalRow> orders, List<InternalRow> lineitem,
                                    StructType customerSchema, StructType ordersSchema, StructType lineitemSchema,
                                    boolean runCPU) {
        SPJARunner spjaRunner = new SPJARunner(
                customer,
                orders,
                lineitem,
                customerSchema,
                ordersSchema,
                lineitemSchema
        );

        spjaRunner.run(runCPU);
    }

    public static void runComputeQuery(List<InternalRow> lineitem, StructType lineitemSchema, boolean runCPU) {
        ComputeRunner computeRunner = new ComputeRunner(
                lineitem,
                lineitemSchema
        );

        computeRunner.run(runCPU);
    }

    public static void runMemoryQuery(
            List<InternalRow> part, StructType partSchema,
            List<InternalRow> supplier, StructType supplierSchema,
            List<InternalRow> lineitem, StructType lineitemSchema,
            List<InternalRow> partsupp, StructType partsuppSchema,
            List<InternalRow> orders, StructType ordersSchema,
            List<InternalRow> nation, StructType nationSchema,
            boolean runCPU
    ) {
        MemoryRunner memoryRunner = new MemoryRunner(
                part,
                supplier,
                lineitem,
                partsupp,
                orders,
                nation,
                partSchema,
                supplierSchema,
                lineitemSchema,
                partsuppSchema,
                ordersSchema,
                nationSchema
        );

        memoryRunner.run(runCPU);
    }

    public static Process runNvidiaSMI(String[] metrics, int interval) {
        Process p = null;
        try {
            StringBuilder command = new StringBuilder("nvidia-smi --query-gpu=");
            for (String metric : metrics) {
                command.append(metric).append(",");
            }
            command.append(" --format=csv");
            command.append(" -lms ");
            command.append(interval);
            command.append(" -f gpu.metrics");
            System.out.println("SMI Command: " + command.toString());
            p = Runtime.getRuntime().exec(new String[]{
                    "bash",
                    "-c",
                    command.toString()});
        } catch (IOException e) {
            System.out.println("NvidiaSMI execution failed: " + e.getMessage());
        }

        return p;
    }

    public static Process runIntelPCM() {
        Process p = null;
        try {
//            StringBuilder command = new StringBuilder("pcm-power 0.1 > cpu.metrics");
//            System.out.println("PCM Command: " + command.toString());
//            p = Runtime.getRuntime().exec(new String[]{
//                    "bash",
//                    "-c",
//                    command.toString()});
            ProcessBuilder processBuilder = new ProcessBuilder("pcm-power", "0.1");
            File outputFile = new File("cpu.metrics");
            processBuilder.redirectOutput(outputFile);
            p = processBuilder.start();
        } catch (IOException e) {
            System.out.println("Intel PCM execution failed: " + e.getMessage());
        }

        return p;
    }

    public static void endProcess(Process p) {
        if (p != null) {
            System.out.println("Destroying process");
            p.destroyForcibly();
        }
    }

    public static RunConfig loadRunConfig(String filename) {
        Yaml yaml = new Yaml();
        try {
            String yamlString = FileUtils.readFileToString(new File(filename), "UTF-8");
            return yaml.loadAs(yamlString, RunConfig.class);
        } catch (Exception e) {
            e.printStackTrace();
        }

        return new RunConfig();
    }

    public static void main(String[] args) throws Exception {
        System.out.println(DateParser.stringToDate(UTF8String.fromString("1996-01-02")));

        boolean runCPU = Boolean.parseBoolean(args[0]);
        String operatorName = args[1];

        RunConfig runConfig = loadRunConfig("configs/" + operatorName + "/" + "runconfig.yaml");
        System.out.println(runConfig);

        HashMap<String, ArrayList<InternalRow>> data = new HashMap<>();
        HashMap<String, StructType> schemas = new HashMap<>();


        for (String tableName : runConfig.getTables()) {
            System.out.println(tableName);
            data.put(tableName, materializeData(tableName, operatorName));
            schemas.put(tableName, readSchema(tableName, operatorName).getProjectedSchema());
        }

        //System.out.println("Part table row Size: ");
        //System.out.println(Utils.getRowSize(data.get("part").get(0), schemas.get("part")));

        Process p = null;
        if (!runCPU) {
            p = runNvidiaSMI(new String[]{
                    "timestamp",
                    "name",
                    "pci.bus_id",
                    "driver_version",
                    "pstate",
                    "pcie.link.gen.max",
                    "pcie.link.gen.current",
                    "temperature.gpu",
                    "utilization.gpu",
                    "utilization.memory",
                    "memory.total",
                    "memory.free",
                    "memory.used",
                    "power.draw"
            }, 1);
        } else {
            p = runIntelPCM();
        }
        switch (operatorName) {
            case "scan": {
                String tableName = args[2];
                runScanOperator(
                        data.get(tableName),
                        runCPU
                );

                break;
            }
            case "filter": {
                String tableName = args[2];
                int key = Integer.parseInt(args[3]);
                runFilterOperator(
                        data.get(tableName),
                        key,
                        runCPU
                );
                break;
            }
            case "project": {
                String tableName = args[2];
                int startingIndex = Integer.parseInt(args[3]);
                int projectSize = Integer.parseInt(args[4]);
                runProjectOperator(
                        data.get(tableName),
                        schemas.get(tableName),
                        startingIndex,
                        projectSize,
                        runCPU
                );
                break;
            }
            case "sort": {
                String tableName = args[2];
                int key = Integer.parseInt(args[3]);
                runSortOperator(
                        data.get(tableName),
                        schemas.get(tableName),
                        key,
                        runCPU
                );
                break;
            }
            case "groupby": {
                String tableName = args[2];
                int key = Integer.parseInt(args[3]);
                runGroupByOperator(
                        data.get(tableName),
                        key,
                        runCPU
                );
                break;
            }
            case "aggregation": {
                String tableName = args[2];
                int key = Integer.parseInt(args[3]);
                runAggregationOperator(
                        data.get(tableName),
                        key,
                        runCPU
                );
                break;
            }
            case "nestedloopjoin": {
                String firstTableName = args[2];
                String secondTableName = args[3];
                int firstKey = Integer.parseInt(args[4]);
                int secondKey = Integer.parseInt(args[5]);
                runNestedLoopJoinOperator(
                        data.get(firstTableName),
                        data.get(secondTableName),
                        firstKey,
                        secondKey,
                        runCPU
                );
                break;
            }
            case "sortmergejoin": {
                String firstTableName = args[2];
                String secondTableName = args[3];
                int firstKey = Integer.parseInt(args[4]);
                int secondKey = Integer.parseInt(args[5]);
                runSortMergeJoinOperator(
                        data.get(firstTableName),
                        data.get(secondTableName),
                        firstKey,
                        secondKey,
                        runCPU
                );
                break;
            }
            case "hashjoin":
                String firstTableName = args[2];
                String secondTableName = args[3];
                int firstKey = Integer.parseInt(args[4]);
                int secondKey = Integer.parseInt(args[5]);
                int hashMapSize = Integer.parseInt(args[6]);
                runHashJoinOperator(
                        data.get(firstTableName),
                        data.get(secondTableName),
                        schemas.get(firstTableName),
                        schemas.get(secondTableName),
                        firstKey,
                        secondKey,
                        hashMapSize,
                        runCPU
                );
                break;
            case "spja":
                runSPJAQuery(
                        data.get("customer"),
                        data.get("orders"),
                        data.get("lineitem"),
                        schemas.get("customer"),
                        schemas.get("orders"),
                        schemas.get("lineitem"),
                        runCPU
                );
                break;
            case "compute":
                runComputeQuery(
                        data.get("lineitem"),
                        schemas.get("lineitem"),
                        runCPU
                );
                break;
            case "memory":
                runMemoryQuery(
                        data.get("part"), schemas.get("part"),
                        data.get("supplier"), schemas.get("supplier"),
                        data.get("lineitem"), schemas.get("lineitem"),
                        data.get("partsupp"), schemas.get("partsupp"),
                        data.get("orders"), schemas.get("orders"),
                        data.get("nation"), schemas.get("nation"),
                        runCPU
                );
                break;
            default:
                throw new IllegalStateException("Unexpected value: " + operatorName);
        }

        /*
            Run different operator examples for lineitem and supplier tables.
        */

//        runScanOperator(lineitemRecords, runCPU);
//        runFilterOperator(lineitemRecords, 1, runCPU);
//        runProjectOperator(lineitemRecords, lineitemSchema, 4, 4, runCPU);
//        runSortOperator(lineitemRecords, lineitemSchema, 1, runCPU);
//        runGroupByOperator(lineitemRecords, 1, runCPU);
//        runAggregationOperator(lineitemRecords, 1, runCPU);
//        runNestedLoopJoinOperator(lineitemRecords, supplierRecords, 1, 0, runCPU);
//        runSortMergeJoinOperator(supplierRecords, lineitemRecords, 0, 1, runCPU);
//        runHashJoinOperator(supplierRecords, lineitemRecords, supplierSchema, lineitemSchema, 0,
//                1, 100000, runCPU);

        System.out.println("Process command: " + p.info().command());
        System.out.println("Process number: " + p.pid());
        endProcess(p);
    }
}