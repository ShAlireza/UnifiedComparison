package org.fdl.operators.aggregation;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.RunMode;

import java.util.List;

public class AggregationRunner {
    private final List<InternalRow> listInput;
    private final int key;

    public AggregationRunner(List<InternalRow> listInput, int key) {
        this.listInput = listInput;
        this.key = key;
    }

    public void run(RunMode runMode) {
        boolean runCPU = runMode == RunMode.MULTICORE;

        Aggregation aggregation = new Aggregation(
                listInput,
                key,
                runCPU
        );

        aggregation.run();

        System.out.println("Aggregation time: " + aggregation.getExecutionTime());
    }
}
