package acceleration.operators.memory;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.util.List;

public class MemoryRunner {
    private final List<InternalRow> part;
    private final List<InternalRow> supplier;
    private final List<InternalRow> lineitem;
    private final List<InternalRow> partsupp;
    private final List<InternalRow> orders;
    private final List<InternalRow> nation;
    private final StructType partSchema;
    private final StructType supplierSchema;
    private final StructType lineitemSchema;
    private final StructType partsuppSchema;
    private final StructType ordersSchema;
    private final StructType nationSchema;
    private long executionTime;
    private TornadoExecutionPlan executionPlan;
    private LongArray results;
    private long tornadoDataGenerationTime;

    public MemoryRunner(
            List<InternalRow> part,
            List<InternalRow> supplier,
            List<InternalRow> lineitem,
            List<InternalRow> partsupp,
            List<InternalRow> orders,
            List<InternalRow> nation,
            StructType partSchema,
            StructType supplierSchema,
            StructType lineitemSchema,
            StructType partsuppSchema,
            StructType ordersSchema,
            StructType nationSchema
    ) {
        this.part = part;
        this.supplier = supplier;
        this.lineitem = lineitem;
        this.partsupp = partsupp;
        this.orders = orders;
        this.nation = nation;

        this.partSchema = partSchema;
        this.supplierSchema = supplierSchema;
        this.lineitemSchema = lineitemSchema;
        this.partsuppSchema = partsuppSchema;
        this.ordersSchema = ordersSchema;
        this.nationSchema = nationSchema;
    }

    public void run(boolean runCPU) {
        long start = System.nanoTime();
        Memory memory = new Memory(
                this.part,
                this.supplier,
                this.lineitem,
                this.partsupp,
                this.orders,
                this.nation,
                this.partSchema,
                this.supplierSchema,
                this.lineitemSchema,
                this.partsuppSchema,
                this.ordersSchema,
                this.nationSchema,
                runCPU
        );

        memory.run();
        long totalTime = System.nanoTime() - start;


        System.out.println("Total Compute time: " + totalTime);
        System.out.println("Total TornadoVM Data Generation time: " + memory.getTornadoDataGenerationTime());
        System.out.println("Total TornadoVM execution time: " + memory.getExecutionTime());

        System.out.println("Memory result: " + memory.getResults().get(0));

//        memory.validateFilterPart();
    }
}
