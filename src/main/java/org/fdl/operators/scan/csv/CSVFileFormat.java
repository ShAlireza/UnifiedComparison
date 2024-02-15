package org.fdl.operators.scan.csv;

import org.apache.hadoop.conf.Configuration;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.execution.datasources.*;
import org.apache.spark.sql.types.*;
import scala.Tuple2;
import scala.collection.Iterator;
import scala.collection.immutable.Map;
import scala.collection.immutable.HashMap;

import java.util.ArrayList;


public class CSVFileFormat implements Runnable {
    final private PartitionedFile file;
    final private StructType dataSchema;
    final private StructType requiredSchema;
    private ArrayList<InternalRow> materializedData;

    public CSVFileFormat(PartitionedFile file, StructType dataSchema, StructType requiredSchema) {
        this.file = file;
        this.dataSchema = dataSchema;
        this.requiredSchema = requiredSchema;
        this.materializedData = new ArrayList<>();
    }

    @Override
    public void run() {
        Iterator<InternalRow> recordsIterator = buildReader();
        long startMaterialization = System.nanoTime();
        while (recordsIterator.hasNext()) {
            InternalRow row = recordsIterator.next();
            this.materializedData.add(row.copy());
        }
        long endMaterialization = System.nanoTime();

        System.out.println("Partition " + this.file.urlEncodedPath()
                + " Materialization time: " + (endMaterialization - startMaterialization));
    }

    public Iterator<InternalRow> buildReader() {
        boolean columnPruning = true;
        Map<String, String> options = new HashMap<String, String>().$plus(
                Tuple2.apply("delimiter", "|")).$plus(Tuple2.apply("header", "true"));

        CSVOptions parsedOptions = new CSVOptions(
                options,
                columnPruning,
                "UTC",
                "_corrupt_record"
        );

        Configuration conf = new Configuration();

        UnivocityParser parser = new UnivocityParser(
                dataSchema,
                requiredSchema,
                parsedOptions,
                null
        );
        StructType schema;
        schema = requiredSchema;
        boolean isStartOfFile = file.start() == 0;
        CSVHeaderChecker headerChecker = new CSVHeaderChecker(
                schema, parsedOptions, file.urlEncodedPath(), isStartOfFile
        );
        return CSVDataSource.apply(parsedOptions).readFile(
                conf,
                file,
                parser,
                headerChecker,
                requiredSchema
        );
    }

    @Override
    public String toString() {
        return "CSV";
    }

    @Override
    public int hashCode() {
        return getClass().hashCode();
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof CSVFileFormat;
    }

    public ArrayList<InternalRow> getMaterializedData() {
        return materializedData;
    }

    public float[] getColumn() {
        float[] column = new float[this.materializedData.size()];
        for (int i = 0; i < this.materializedData.size(); i++) {
            column[i] = this.materializedData.get(i).getFloat(0);
        }
        return column;
    }
}