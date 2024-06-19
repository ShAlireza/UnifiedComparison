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

        int[] customerFirstEnding = new int[this.customer.size() * this.customerSchema.length() * 2];
        byte[] customerBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.customer, this.customerSchema, customerFirstEnding)
        );

        int[] ordersFirstEnding = new int[this.orders.size() * this.ordersSchema.length() * 2];
        byte[] ordersBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.orders, this.ordersSchema, ordersFirstEnding)
        );

        int[] lineitemFirstEnding = new int[this.lineitem.size() * this.lineitemSchema.length() * 2];
        byte[] lineitemBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.lineitem, this.lineitemSchema, lineitemFirstEnding)
        );

        ByteArray customerByteArray = ByteArray.fromArray(customerBytes);
        IntArray customerFirstEndingIntArray = IntArray.fromArray(customerFirstEnding);

        ByteArray ordersByteArray = ByteArray.fromArray(ordersBytes);
        IntArray ordersFirstEndingIntArray = IntArray.fromArray(ordersFirstEnding);

        ByteArray lineitemByteArray = ByteArray.fromArray(lineitemBytes);
        IntArray lineitemFirstEndingIntArray = IntArray.fromArray(lineitemFirstEnding);

        IntArray results = IntArray.fromElements(0);

        this.tornadoDataGenerationTime = System.nanoTime() - start;

        TornadoDevice device = this.getDevice();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(
                        DataTransferMode.FIRST_EXECUTION,
                        customerByteArray, customerFirstEndingIntArray,
                        ordersByteArray, ordersFirstEndingIntArray,
                        lineitemByteArray, lineitemFirstEndingIntArray
                )
                .prebuiltTask("t0",
                        "q3",
                        Config.getInstance().getKernelsDir() + "/spja.cl",
                        new Object[]{customerByteArray, customerFirstEndingIntArray,
                                ordersByteArray, ordersFirstEndingIntArray,
                                lineitemByteArray, lineitemFirstEndingIntArray, results},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE,
                                Access.READ_WRITE, Access.READ_WRITE,
                                Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{orders.size(), customer.size(), lineitem.size()})
                .transferToHost(DataTransferMode.FIRST_EXECUTION, results);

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
    }

    public void run() {
        long start = System.nanoTime();
        executionPlan.execute();
        executionTime = System.nanoTime() - start;

        System.out.println("Results: ");
        System.out.println(this.results.get(0));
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
