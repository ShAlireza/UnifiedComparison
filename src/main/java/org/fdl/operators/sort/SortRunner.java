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
    private final List<InternalRow> sortInput;
    private final StructType schema;
    final private int key;

    public SortRunner(List<InternalRow> sortInput, StructType schema, int key) {
        this.sortInput = sortInput;
        this.schema = schema;
        this.key = key;
    }

    public void run(boolean runCPU) {
        long start = System.nanoTime();

        Sort sort = new Sort(
                this.sortInput,
                this.schema,
                key,
                runCPU
        );
        sort.run();

        long sortTime = System.nanoTime() - start;

        List<InternalRow> result = sort.getMaterializedResult();

        long[] resultKeysColumn = new long[result.size()];

        System.out.println("Checking result correctness!");
        for (int i = 0; i < result.size(); i++) {
            resultKeysColumn[i] = result.get(i).getInt(1);
        }
        System.out.println("First key: " + resultKeysColumn[0]);
        System.out.println("Middle key: " + resultKeysColumn[(resultKeysColumn.length - 1) / 2]);
        System.out.println("Last key: " + resultKeysColumn[resultKeysColumn.length - 1]);

        if (Utils.isSorted(resultKeysColumn))
            System.out.println("Input successfully sorted!");
        else
            System.out.println("Sort failed!");

        System.out.println("Total Sort time: " + sortTime);
        System.out.println("Total TornadoVM Data Generation time: " + sort.getTornadoDataGenerationTime());
        System.out.println("Total TornadoVM execution time: " + sort.getExecutionTime());
        System.out.println("Total Sort Kernel Time: " + sort.getTotalKernelTime());
    }
}
