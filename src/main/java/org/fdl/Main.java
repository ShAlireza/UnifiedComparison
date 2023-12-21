package org.fdl;

import org.apache.commons.csv.CSVRecord;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.*;
import org.fdl.classes.Runner;
import org.fdl.plan.QueryPlan;
import scala.collection.Iterator;
import scala.collection.JavaConverters;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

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
//        CSVReader reader = new CSVReader("fdl");
//        List<CSVRecord> lineitemRecords = reader.readCSVRecords("lineitem2.tbl");
//        List<CSVRecord> supplierRecords = reader.readCSVRecords("supplier.tbl");
//        List<CSVRecord> nationRecords = reader.readCSVRecords("nation.tbl");
//        List<CSVRecord> ordersRecords = reader.readCSVRecords("orders.tbl");
//
//
//        Schema lineitemSchema = new Schema("lineitemConfig.yaml");
//        InternalRow[] lineitemInternalRows = lineitemSchema.generateInternalRows(lineitemRecords);
//        StructType outputSchema = lineitemSchema.getOutputSchema();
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
//        Iterator<InternalRow> linitems = JavaConverters.asScalaIteratorConverter(Arrays.asList(lineitemInternalRows).iterator()).asScala();
//        Iterator<InternalRow> supplier = JavaConverters.asScalaIteratorConverter(Arrays.asList(supplierInternalRows).iterator()).asScala();
//        Iterator<InternalRow> nation = JavaConverters.asScalaIteratorConverter(Arrays.asList(nationInternalRows).iterator()).asScala();
//        Iterator<InternalRow> orders = JavaConverters.asScalaIteratorConverter(Arrays.asList(ordersInternalRows).iterator()).asScala();
//        Iterator<InternalRow>[] inputs = new Iterator[] {
//                linitems,
//                supplier,
//                nation,
//                orders
//        };
//
//        Runner runner = new Runner("src/main/java/org/fdl/classes");
//        ArrayList<InternalRow> results = runner.run(inputs);
//
//        printInternalRows(results);
//        printInternalRows(results, outputSchema);
        QueryPlan plan = new QueryPlan("src/main/java/org/fdl/classes", 2, "queryPlan.yaml", "query3");
        System.out.println(plan);
    }
}