package org.fdl;

import org.apache.commons.csv.CSVRecord;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.*;
import org.fdl.classes.Runner;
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
        CSVReader reader = new CSVReader("fdl");
        List<CSVRecord> records = reader.readCSVRecords("lineitem2.tbl");

        Schema schema = new Schema("config.yaml");
        InternalRow[] internalRows = schema.generateInternalRows(records);
        StructType outputSchema = schema.getOutputSchema();

        Iterator<InternalRow> input = JavaConverters.asScalaIteratorConverter(Arrays.asList(internalRows).iterator()).asScala();
        Iterator<InternalRow>[] inputs = new Iterator[] {input};

        Runner runner = new Runner("src/main/java/org/fdl/classes");
        ArrayList<InternalRow> results = runner.run(inputs);

        printInternalRows(results);
        printInternalRows(results, outputSchema);
    }
}