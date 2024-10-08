package acceleration.operators.spja;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.List;

public class SPJARunner {
    private final List<InternalRow> customer;
    private final List<InternalRow> orders;
    private final List<InternalRow> lineitem;
    private final StructType customerSchema;
    private final StructType ordersSchema;
    private final StructType lineitemSchema;
    private long executionTime;
    private TornadoExecutionPlan executionPlan;
    private IntArray results;

    public SPJARunner(
            List<InternalRow> customer,
            List<InternalRow> orders,
            List<InternalRow> lineitem,
            StructType customerSchema,
            StructType ordersSchema,
            StructType lineitemSchema
    ) {
        this.customer = customer;
        this.orders = orders;
        this.lineitem = lineitem;

        this.customerSchema = customerSchema;
        this.ordersSchema = ordersSchema;
        this.lineitemSchema = lineitemSchema;
    }
    public void run(boolean runCPU) {
        long start = System.nanoTime();
        SPJA spja = new SPJA(
                customer,
                orders,
                lineitem,
                customerSchema,
                ordersSchema,
                lineitemSchema,
                runCPU
        );

        spja.run();
        long totalTime = System.nanoTime() - start;

//        spja.validateLineitemFilter();
//        spja.validateOrdersFilter();
//        spja.validateCustomerFilter();

        System.out.println("Total SPJA time: " + totalTime);
        System.out.println("Total TornadoVM Data Generation time: " + spja.getTornadoDataGenerationTime());
        System.out.println("Total TornadoVM execution time: " + spja.getExecutionTime());

        System.out.println("SPJA Final Result: " + spja.getResults().get(0));
    }
}
