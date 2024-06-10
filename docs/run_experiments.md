# Loading Data

To load data you should first call the  `materializeData()` method.
This method returns an ArrayList<InternalRow> which is the input for
all operators. The input for this method is the `tableName`. Tables are 
stored in the data directory with the `{tableName}.tbl` format.

```java
ArrayList<InternalRow> lineitemRecords = materializeData("lineItem");

```

Some operators also need the `Schema` (of type `StructType`) of the table in order to generate
byte arrays from the whole table. You can use `readSchema()` method to
get the `Schema` of a table. You should call `getProjectedSchema()` on the
returned value to get the final `StructType` object used for generating columns.
The input for `readSchema` is just like the `materializeData`, the `tableName`.

```java
StructType lineitemSchema = readSchema("lineItem").getProjectedSchema();
```


# Running Operators

Now with having the data you can move on to running operators.
There are driver functions in Main.java to help you with running
operators with ease. Here we'll explain each function briefly.

## Scan

```java
public static void runScanOperator(List<InternalRow> rows, boolean runCPU);
```

### Inputs

* `rows`: Input Data
* `runCPU`: a boolean flag to separate CPU and DEVICE executions.


## Filter

```java
public static void runFilterOperator(List<InternalRow> rows, boolean runCPU);
```

### Inputs

* `rows`: Input Data
* `runCPU`: a boolean flag to separate CPU and DEVICE executions.

## Project

```java
public static void runProjectOperator(List<InternalRow> rows, StructType schema, int projectStartIndex,
                                      int projectSize, boolean runCPU);
```

* `rows`: Input Data
* `schema`: Schema for the input data
* `projectStartIndex`: suppose each row is a byte array. This number specifies the starting
   index (byte number) for our project operation.
* `projectSize`: with having starting index (byte number) we also need the project size 
   to extract the exact portion of row that we want.
* `runCPU`: a boolean flag to separate CPU and DEVICE executions.

## Sort

```java
public static void runSortOperator(List<InternalRow> rows, StructType schema, boolean runCPU);
```

* `rows`: Input Data
* `schema`: Schema for the input data
* `runCPU`: a boolean flag to separate CPU and DEVICE executions.

## GroupBy

```java
public static void runGroupByOperator(List<InternalRow> rows, int key, boolean runCPU);
```

* `rows`: Input Data
* `key`: The index of the key in input data rows
* `runCPU`: a boolean flag to separate CPU and DEVICE executions.

## Aggregation

```java
public static void runAggregationOperator(List<InternalRow> rows, int key, boolean runCPU);
```

* `rows`: Input Data
* `key`: The index of the key in input data rows
* `runCPU`: a boolean flag to separate CPU and DEVICE executions.

## NestedLoop Join

```java
public static void runNestedLoopJoinOperator(List<InternalRow> firstTable, List<InternalRow> secondTable,
                                             int firstKey, int secondKey, boolean runCPU);
```

* `firstTable`: first table input data
* `secondTable`: second table input data
* `firstKey`: the index of the join key for the first table data rows
* `secondKey`: the index of the join key for the second table data rows
* `runCPU`: a boolean flag to separate CPU and DEVICE executions.

## Sort-Merge Join

```java
public static void runSortMergeJoinOperator(List<InternalRow> firstTable, List<InternalRow> secondTable,
                                            int firstKey, int secondKey, boolean runCPU);
```

* `firstTable`: first table input data
* `secondTable`: second table input data
* `firstKey`: the index of the join key for the first table data rows
* `secondKey`: the index of the join key for the second table data rows
* `runCPU`: a boolean flag to separate CPU and DEVICE executions.

## Hash Join

```java
public static void runHashJoinOperator(List<InternalRow> firstTable, List<InternalRow> secondTable,
                                       StructType firstTableSchema, StructType secondTableSchema,
                                       int firstTableKey, int secondTableKey, int hashmapCapacity, boolean runCPU);
```

* `firstTable`: first table input data
* `secondTable`: second table input data
* `firstTableSchema`: schema of the first table
* `secondTableSchema`: schema of the second table
* `firstKey`: the index of the join key for the first table data rows
* `secondKey`: the index of the join key for the second table data rows
* `hashmapCapacity`: the total capacity of our hashmap in hash join
* `runCPU`: a boolean flag to separate CPU and DEVICE executions.
