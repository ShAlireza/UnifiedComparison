package acceleration.operators.hashmap;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import acceleration.operators.RunMode;

import java.util.List;

public class HashmapRunner {
    private final List<InternalRow> listInput;
    private final StructType schema;
    private final int key;
    private final int capacity;

    public HashmapRunner(List<InternalRow> listInput, StructType schema, int capacity, int key) {
        this.listInput = listInput;
        this.schema = schema;
        this.capacity = capacity;
        this.key = key;
    }

    public void run(RunMode runMode) {
        boolean runCPU = runMode == RunMode.MULTICORE;

        Hashmap hashmap = new Hashmap(
                listInput,
                schema,
                capacity,
                key,
                runCPU
        );

        hashmap.run();
        System.out.println("Hashmap time: " + hashmap.getExecutionTime());
    }
}
