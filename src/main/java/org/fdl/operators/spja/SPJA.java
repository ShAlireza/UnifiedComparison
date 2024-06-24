package org.fdl.operators.spja;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.Config;
import org.fdl.Utils;
import org.fdl.operators.Operator;
import org.jetbrains.annotations.NotNull;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.exceptions.TornadoExecutionPlanException;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.Iterator;
import java.util.List;

public class SPJA extends Operator {

    private final List<InternalRow> customer;
    private final List<InternalRow> orders;
    private final List<InternalRow> lineitem;
    private final StructType customerSchema;
    private final StructType ordersSchema;
    private final StructType lineitemSchema;
    private long executionTime;
    private TornadoExecutionPlan executionPlan;
    private IntArray results;
    private ByteArray filterLineitemResults;
    private long tornadoDataGenerationTime;

    public SPJA(
            List<InternalRow> customer,
            List<InternalRow> orders,
            List<InternalRow> lineitem,
            StructType customerSchema,
            StructType ordersSchema,
            StructType lineitemSchema,
            boolean runCPU
    ) {
        this.customer = customer;
        this.orders = orders;
        this.lineitem = lineitem;

        this.customerSchema = customerSchema;
        this.ordersSchema = ordersSchema;
        this.lineitemSchema = lineitemSchema;

        this.runCPU = runCPU;

        this.tornadoSetup();
    }


    private void tornadoSetup() {
        long start = System.nanoTime();

        byte[] customerBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.customer, this.customerSchema, 0)
        );

        byte[] ordersBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.orders, this.ordersSchema, 0)
        );

        byte[] lineitemBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.lineitem, this.lineitemSchema, 0)
        );

        System.out.println(Utils.getRowSize(this.lineitem.get(0), this.lineitemSchema));
        for (int i = 0; i < this.lineitem.size(); i++) {
            if (Utils.getRowSize(this.lineitem.get(i), this.lineitemSchema) != 8) {
                System.out.println("Row " + i + " has size: " + Utils.getRowSize(this.lineitem.get(i), this.lineitemSchema));
            }
        }

        ByteArray customerByteArray = ByteArray.fromArray(customerBytes);

        ByteArray ordersByteArray = ByteArray.fromArray(ordersBytes);

        ByteArray lineitemByteArray = ByteArray.fromArray(lineitemBytes);

        System.out.println("LineitemBytes size: " + lineitemByteArray.getNumBytesOfSegmentWithHeader());

        IntArray results = IntArray.fromElements(0);
        ByteArray filterLineitemResults = new ByteArray(this.lineitem.size());

        this.tornadoDataGenerationTime = System.nanoTime() - start;

        TornadoDevice device = this.getDevice();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(
                        DataTransferMode.EVERY_EXECUTION,
                        lineitemByteArray
                )
                .prebuiltTask("t0",
                        "filterLineitem",
                        Config.getInstance().getKernelsDir() + "/spja.cl",
                        new Object[]{lineitemByteArray, filterLineitemResults},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{lineitem.size()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, filterLineitemResults);

        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        taskGraph.snapshot()
                ).withDevice(device)
        ) {
            this.executionPlan = tempExecutionPlan;
        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        this.executionPlan.withWarmUp();
        this.results = results;
        this.filterLineitemResults = filterLineitemResults;
    }

    public void run() {
        long start = System.nanoTime();
        executionPlan.execute();
        executionTime = System.nanoTime() - start;

        System.out.println("Results: ");
        System.out.println(this.results.get(0));

        int counter = 0;
        for (int i = 0; i < this.filterLineitemResults.getSize(); i++) {
            if (this.filterLineitemResults.get(i) == 1)
                counter++;
        }

        System.out.println("Tornado Filter Results: " + counter);

        counter = 0;
        for (int i = 0; i < this.lineitem.size(); i++) {
//            if (this.lineitem.get(i).getInt(0) > 9204)
            if (this.lineitem.get(i).getInt(0) < 100)
                counter++;
        }

        System.out.println("CPU Filter Results: " + counter);
    }

    public long getExecutionTime() {
        return executionTime;
    }

    public long getTornadoDataGenerationTime() {
        return tornadoDataGenerationTime;
    }

    @NotNull
    @Override
    public Iterator<InternalRow> iterator() {
        return null;
    }
}
