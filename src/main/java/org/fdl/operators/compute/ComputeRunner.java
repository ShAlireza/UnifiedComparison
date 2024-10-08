package org.fdl.operators.compute;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.List;

public class ComputeRunner {
    private final List<InternalRow> lineitem;
    private final StructType lineitemSchema;
    private long executionTime;

    public ComputeRunner(
            List<InternalRow> lineitem,
            StructType lineitemSchema
    ) {
        this.lineitem = lineitem;

        this.lineitemSchema = lineitemSchema;
    }
    public void run(boolean runCPU) {
        long start = System.nanoTime();
        Compute compute = new Compute(
                lineitem,
                lineitemSchema,
                runCPU
        );

        compute.run();
        long totalTime = System.nanoTime() - start;


//        compute.validate();
        System.out.println("Total Compute time: " + totalTime);
        System.out.println("Total TornadoVM Data Generation time: " + compute.getTornadoDataGenerationTime());
        System.out.println("Total TornadoVM execution time: " + compute.getExecutionTime());
    }
}
