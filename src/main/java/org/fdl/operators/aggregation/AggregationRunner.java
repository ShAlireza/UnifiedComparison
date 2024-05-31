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

    public void run(boolean runCPU) {
        long start = System.nanoTime();

        Aggregation aggregation = new Aggregation(
                listInput,
                key,
                runCPU
        );
        long totalTime = System.nanoTime() - start;

        aggregation.run();

        System.out.println("Aggregation execution time: " + aggregation.getExecutionTime());
        System.out.println("Aggregation total execution time: " + totalTime);
        System.out.println("Aggregation Tornado Data Generation time: " + aggregation.getTornadoDataGenerationTime());

        aggregation.validate();
    }
}
