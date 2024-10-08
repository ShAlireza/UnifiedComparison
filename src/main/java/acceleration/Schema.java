package acceleration;

import org.apache.commons.csv.CSVRecord;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.*;
import org.apache.spark.unsafe.types.UTF8String;
import org.yaml.snakeyaml.Yaml;
import scala.collection.JavaConverters;
import scala.collection.Seq;


import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.InputStream;
import java.util.*;
import java.util.function.Function;


public class Schema {
    private final String filePath;

    private ArrayList<Map<String, String>> columns;

    private ArrayList<Map<String, String>> projectedColumns;

    private ArrayList<Map<String, String>> outputColumns;

    private HashMap<String, Function<String, ?>> typeMapping = new HashMap<>();

    private HashMap<String, DataType> outputTypeMapping = new HashMap<>();

    private void init() {
        this.typeMapping.put("string", input -> UTF8String.fromString(input));
        this.typeMapping.put("short", input -> Short.parseShort(input));
        this.typeMapping.put("int", input -> Integer.parseInt(input));
        this.typeMapping.put("long", input -> Long.parseLong(input));
        this.typeMapping.put("float", input -> Float.parseFloat(input));
        this.typeMapping.put("double", input -> Double.parseDouble(input));
        this.typeMapping.put("date", input -> Schema.timestamp(input));

        this.outputTypeMapping.put("string", DataTypes.StringType);
        this.outputTypeMapping.put("short", DataTypes.ShortType);
        this.outputTypeMapping.put("int", DataTypes.IntegerType);
        this.outputTypeMapping.put("long", DataTypes.LongType);
        this.outputTypeMapping.put("float", DataTypes.FloatType);
        this.outputTypeMapping.put("double", DataTypes.DoubleType);
        this.outputTypeMapping.put("date", DataTypes.DateType);
    }

    public static int timestamp(String date) {
        UTF8String utf8Date = UTF8String.fromString(date);
        UTF8String gmtUtf8 = UTF8String.fromString("GMT");
        UTF8String utf8String = utf8Date.replace(gmtUtf8, UTF8String.EMPTY_UTF8);

        return (int) DateParser.stringToDate(utf8String).get();
    }

    public Schema(String filePath) {
        this.filePath = filePath;
        this.readConfig();
        this.init();
    }

    public void readConfig() {
        try {
            InputStream inputStream = new FileInputStream(this.filePath);

            Yaml yaml = new Yaml();
            Map<String, ArrayList<Map<String, String>>> data = yaml.load(inputStream);
            this.setColumns(data.get("columns"));
            this.setOutputColumns(data.get("outputColumns"));
            this.setProjectedColumns(data.get("projectedColumns"));
            System.out.println("Input Column Types: " + getColumns());
            System.out.println("Output Column Types: " + getOutputColumns());

        } catch (FileNotFoundException e) {
            System.out.println(e);
        }
    }

    public InternalRow[] generateInternalRows(List<CSVRecord> records) {
        InternalRow[] internalRows = new InternalRow[records.size()];
        System.out.println("Total number of rows while reading csv: " + records.size());
        for (int i = 0; i < records.size(); i++) {
            ArrayList<Object> rowList = new ArrayList<>();
            for (int j = 0; j < records.get(i).size() - 1; j++) {
                rowList.add(this.typeMapping.get(this.columns.get(j).get("type")).apply(records.get(i).get(j)));
            }
            Seq<Object> values = JavaConverters.asScalaBuffer(rowList);
            internalRows[i] = InternalRow.apply(values);
        }

        return internalRows;
    }

    public StructType getOutputSchema() {
        StructField[] fields = new StructField[this.outputColumns.size()];

        for (int i = 0; i < this.outputColumns.size(); i++) {
            fields[i] = new StructField(
                    "1",
                    this.outputTypeMapping.get(this.outputColumns.get(i).get("type")),
                    true,
                    Metadata.empty()
            );
        }

        return new StructType(fields);
    }

    public StructType getInputSchema() {
        StructField[] fields = new StructField[this.columns.size()];

        for (int i = 0; i < this.columns.size(); i++) {
            fields[i] = new StructField(
                    this.columns.get(i).get("name"),
                    this.outputTypeMapping.get(this.columns.get(i).get("type")),
                    true,
                    Metadata.empty()
            );
        }

        return new StructType(fields);
    }

    public StructType getProjectedSchema() {
        StructField[] fields = new StructField[this.projectedColumns.size()];

        for (int i = 0; i < this.projectedColumns.size(); i++) {
            fields[i] = new StructField(
                    this.projectedColumns.get(i).get("name"),
                    this.outputTypeMapping.get(this.projectedColumns.get(i).get("type")),
                    true,
                    Metadata.empty()
            );
        }
        return new StructType(fields);
    }

    public ArrayList<Map<String, String>> getColumns() {
        return columns;
    }

    public void setColumns(ArrayList<Map<String, String>> columns) {
        this.columns = columns;
    }

    public List<String> getHeaders() {
        ArrayList<String> headers = new ArrayList<>();

        for (Map<String, String> col : this.columns) {
            headers.add(col.get("name"));
        }

        return headers;
    }

    public HashMap<String, DataType> getOutputTypeMapping() {
        return outputTypeMapping;
    }

    public void setOutputColumns(ArrayList<Map<String, String>> outputColumns) {
        this.outputColumns = outputColumns;
    }

    public ArrayList<Map<String, String>> getOutputColumns() {
        return outputColumns;
    }

    public ArrayList<Map<String, String>> getProjectedColumns() {
        return projectedColumns;
    }

    public void setProjectedColumns(ArrayList<Map<String, String>> projectedColumns) {
        this.projectedColumns = projectedColumns;
    }
}
