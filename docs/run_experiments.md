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

```java
StructType lineitemSchema = readSchema(tableName).getProjectedSchema();
```


# Running Operators

Now with having the data you can move on to running operators.

## Scan

runScanOperator();


## Filter

runFilterOperator();

## Project

runProjectOperator();


## Sort

runSortOperator();


## GroupBy

runGroupByOperator():


## Aggregation

runAggregationOperator();


## NestedLoop Join

runNestedLoopJoinOperator();


## Sort-Merge Join

runSortMergeJoinOperator();


## Hash Join

runHashJoinOperator();
