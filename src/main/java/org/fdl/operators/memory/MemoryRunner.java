package org.fdl.operators.memory;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;

import java.util.List;

public class MemoryRunner {
    private final List<InternalRow> lineitem;
    private final StructType lineitemSchema;
    private long executionTime;

    public MemoryRunner(
            List<InternalRow> lineitem,
            StructType lineitemSchema
    ) {
        this.lineitem = lineitem;

        this.lineitemSchema = lineitemSchema;
    }
    public void run(boolean runCPU) {
        long start = System.nanoTime();
        Memory memory = new Memory(
                lineitem,
                lineitemSchema,
                runCPU
        );

        memory.run();
        long totalTime = System.nanoTime() - start;


        memory.validate();
        System.out.println("Total Compute time: " + totalTime);
        System.out.println("Total TornadoVM Data Generation time: " + memory.getTornadoDataGenerationTime());
        System.out.println("Total TornadoVM execution time: " + memory.getExecutionTime());
    }
}
