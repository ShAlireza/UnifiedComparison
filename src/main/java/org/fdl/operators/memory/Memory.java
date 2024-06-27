package org.fdl.operators.memory;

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
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.util.Iterator;
import java.util.List;

public class Memory extends Operator {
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

    public Memory(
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
            StructType nationSchema,
            boolean runCPU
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

        this.runCPU = runCPU;

        this.tornadoSetup();
    }


    private void tornadoSetup() {
        long start = System.nanoTime();

        byte[] partBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.part, this.partSchema, 0)
        );

        byte[] supplierBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.supplier, this.supplierSchema, 0)
        );

        byte[] lineitemBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.lineitem, this.lineitemSchema, 0)
        );

        byte[] partsuppBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.partsupp, this.partsuppSchema, 0)
        );

        byte[] ordersBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.orders, this.ordersSchema, 0)
        );

        byte[] nationBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.nation, this.nationSchema, 0)
        );

        ByteArray partByteArray = ByteArray.fromArray(partBytes);
        ByteArray supplierByteArray = ByteArray.fromArray(supplierBytes);
        ByteArray lineitemByteArray = ByteArray.fromArray(lineitemBytes);

        ByteArray partsuppByteArray = ByteArray.fromArray(partsuppBytes);
        ByteArray ordersByteArray = ByteArray.fromArray(ordersBytes);
        ByteArray nationByteArray = ByteArray.fromArray(nationBytes);

        LongArray result = new LongArray(1);

        this.tornadoDataGenerationTime = System.nanoTime() - start;

        TornadoDevice device = this.getDevice();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(
                        DataTransferMode.EVERY_EXECUTION,
                        lineitemByteArray
                )
                .prebuiltTask("t0",
                        "aggregation",
                        Config.getInstance().getKernelsDir() + "/compute.cl",
                        new Object[]{lineitemByteArray, result},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{lineitem.size()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, result);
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
        this.results = result;
    }


    public void run() {
        long start = System.nanoTime();
        this.executionPlan.execute();
        this.executionTime = System.nanoTime() - start;
    }


    public void validate() {
        long[][][] results = new long[3][2][5];
        for (InternalRow row : this.lineitem) {
            if (row.getInt(6) <= 10561 - 90) {
                int quantity = row.getInt(0);
                float extendedprice = row.getFloat(1);
                float discount = row.getFloat(2);
                float tax = row.getFloat(3);
                int returnflag = row.getInt(4);
                int linestatus = row.getInt(5);

                results[returnflag][linestatus][0] += quantity;
                results[returnflag][linestatus][1] += (long)extendedprice;
                results[returnflag][linestatus][2] += (long)(extendedprice * (1 - discount));
                results[returnflag][linestatus][3] += (long)(extendedprice * (1 - discount) * (1 + tax));
                results[returnflag][linestatus][4] += 1;
            }
        }

        System.out.println("CPU validated output: ");
        for (int i = 0; i < 3; i++) {
            for (int j = 0; j < 2; j++) {
                for (int k = 0; k < 5; k++) {
                    System.out.print(results[i][j][k]);
                    System.out.print(" ");
                }
            }
        }

        System.out.println();
        System.out.println("Tornado output: ");
        for (int i = 0; i < this.results.getSize(); i++) {
            System.out.print(this.results.get(i));
            System.out.print(" ");
        }

        System.out.println();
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

    public LongArray getResults() {
        return results;
    }
}
