package org.fdl.operators.sort;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.*;
import org.apache.spark.sql.catalyst.expressions.SortOrder;
import org.apache.spark.sql.types.StructType;

import org.fdl.Utils;
import org.fdl.operators.RunMode;
import scala.collection.immutable.Seq;

import java.util.List;

public class SortRunner {

//    private StructType schema;
    private final List<UnsafeRow> sortInput;
    private final StructType schema;

    public SortRunner(List<UnsafeRow> sortInput, StructType schema) {
        this.sortInput = sortInput;
        this.schema = schema;
    }

    public void run(RunMode runMode) {
        boolean global = false;

        SortExec sorter = new SortExec(
                (Seq<SortOrder>) SortOrder$.MODULE$.seq(),
                global,
                this.schema
        );

        boolean runCPU = false;
        if (runMode == RunMode.MULTICORE) {
            runCPU = true;
        }

        Sort sort = new Sort(
                this.sortInput,
                this.schema,
                 sorter,
                runCPU
        );

        sort.run();

        List<InternalRow> result = sort.getMaterializedResult();
        long[] resultKeysColumn = new long[result.size()];
        System.out.println("Checking result correctness!");
//        for (int i = 0; i < result.size(); i++) {
//            resultKeysColumn[i] = result.get(i).getLong(1);
//            System.out.println(resultKeysColumn[i]);
//        }
        System.out.println("First key: " + resultKeysColumn[0]);
        System.out.println("Middle key: " + resultKeysColumn[(resultKeysColumn.length - 1) / 2]);
        System.out.println("Last key: " + resultKeysColumn[resultKeysColumn.length - 1]);
        boolean isSorted = Utils.isSorted(resultKeysColumn);
        if (isSorted)
            System.out.println("Input successfully sorted!");
        else
            System.out.println("Sort failed!");


//        sort.getOutputRow().forEach(System.out::println);
        System.out.println("Sort time: " + sort.getExecutionTime());
    }
}
