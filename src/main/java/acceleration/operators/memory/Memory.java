package acceleration.operators.memory;

import acceleration.Config;
import acceleration.Utils;
import acceleration.operators.Operator;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.jetbrains.annotations.NotNull;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.exceptions.TornadoExecutionPlanException;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.util.ArrayList;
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
    private ByteArray filterPartResults;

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
    }


    public int smallestGreaterPower2Number(int number) {
        int n = 1;
        while (n <= number) {
            n *= 2;
        }

        return n;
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

        ByteArray partByteArray = ByteArray.fromArray(partBytes);
        ByteArray supplierByteArray = ByteArray.fromArray(supplierBytes);
        ByteArray lineitemByteArray = ByteArray.fromArray(lineitemBytes);

        ByteArray partsuppByteArray = ByteArray.fromArray(partsuppBytes);
        ByteArray ordersByteArray = ByteArray.fromArray(ordersBytes);

        ByteArray filterPartResults = new ByteArray(this.part.size());

        this.tornadoDataGenerationTime += System.nanoTime() - start;

        TornadoDevice device = this.getDevice();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(
                        DataTransferMode.EVERY_EXECUTION,
                        lineitemByteArray
                )
                .prebuiltTask("t0",
                        "filterPart",
                        Config.getInstance().getKernelsDir() + "/memory/filterPart.cl",
                        new Object[]{partByteArray, filterPartResults},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{this.part.size()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, filterPartResults);
        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        taskGraph.snapshot()
                ).withDevice(device)
        ) {
            tempExecutionPlan.withWarmUp();

            start = System.nanoTime();
            tempExecutionPlan.execute();
            this.executionTime += System.nanoTime() - start;

        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        this.filterPartResults = filterPartResults;

        start = System.nanoTime();
        List<InternalRow> updatedPart = this.applyFilter(this.part, this.filterPartResults);
        byte[] updatedPartBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(updatedPart, new StructType(new StructField[]{new StructField(
                        "partkey",
                        DataTypes.IntegerType,
                        true,
                        Metadata.empty()
                )}), 0)
        );

        ByteArray updatedPartByteArray = ByteArray.fromArray(updatedPartBytes);

        IntArray updatedPartSize = IntArray.fromElements(updatedPart.size());
        int updatedPartHashMapSize = this.smallestGreaterPower2Number(updatedPartSize.get(0));
        IntArray updatedPartHashMask = IntArray.fromElements(2 * updatedPartHashMapSize - 2);
        ByteArray updatedPartHashMap = new ByteArray(updatedPartHashMapSize * 4 * 2);
        updatedPartHashMap.init((byte) 0xff);

        IntArray lineitemSize = IntArray.fromElements(lineitem.size());

        ByteArray joinLineitemPartResults = new ByteArray(this.lineitem.size());

        this.tornadoDataGenerationTime += System.nanoTime() - start;

        TaskGraph insertPartTG = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, updatedPartByteArray, updatedPartSize, updatedPartHashMap, updatedPartHashMask)
                .prebuiltTask("t0",
                        "hashtable_insert_part",
                        Config.getInstance().getKernelsDir() + "/memory/joinLineitemPart.cl",
                        new Object[]{updatedPartHashMap, updatedPartByteArray, updatedPartSize, updatedPartHashMask},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{updatedPartSize.get(0)})
                .transferToHost(DataTransferMode.FIRST_EXECUTION, updatedPartHashMap);

        TaskGraph joinLineitemPartTG = new TaskGraph("s1")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, lineitemByteArray, lineitemSize, updatedPartHashMap, updatedPartHashMask)
                .prebuiltTask("t1",
                        "hashtable_join_lineitemPart",
                        Config.getInstance().getKernelsDir() + "/memory/joinLineitemPart.cl",
                        new Object[]{updatedPartHashMap, lineitemByteArray, lineitemSize, joinLineitemPartResults, updatedPartHashMask},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{lineitemSize.get(0)})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, joinLineitemPartResults);

        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        insertPartTG.snapshot(),
                        joinLineitemPartTG.snapshot()
                ).withDevice(device)
        ) {
            tempExecutionPlan.withWarmUp();

            start = System.nanoTime();
            tempExecutionPlan.execute();
            this.executionTime += System.nanoTime() - start;

        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        start = System.nanoTime();
        List<InternalRow> updatedLineitem = this.applyFilter(this.lineitem, joinLineitemPartResults);
        byte[] updatedLineitemBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(updatedLineitem, this.lineitemSchema, 0)
        );

        ByteArray updatedLineitemByteArray = ByteArray.fromArray(updatedLineitemBytes);
        IntArray joinLineitemSupplier = new IntArray(updatedLineitem.size());
        this.tornadoDataGenerationTime += System.nanoTime() - start;

        IntArray supplierSize = IntArray.fromElements(supplier.size());
        int supplierHashMapSize = this.smallestGreaterPower2Number(supplierSize.get(0));
        IntArray supplierHashMask = IntArray.fromElements(2 * supplierHashMapSize - 2);
        ByteArray supplierHashMap = new ByteArray(supplierHashMapSize * 4 * 2);
        supplierHashMap.init((byte) 0xff);

        IntArray updatedLineitemSize = IntArray.fromElements(updatedLineitem.size());

        TaskGraph insertSupplierTG = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, supplierByteArray, supplierSize, supplierHashMap, supplierHashMask)
                .prebuiltTask("t0",
                        "hashtable_insert_supplier",
                        Config.getInstance().getKernelsDir() + "/memory/joinLineitemSupplier.cl",
                        new Object[]{supplierHashMap, supplierByteArray, supplierSize, supplierHashMask},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{supplierSize.get(0)})
                .transferToHost(DataTransferMode.FIRST_EXECUTION, supplierHashMap);

        TaskGraph joinLineitemSupplierTG = new TaskGraph("s1")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, updatedLineitemByteArray, updatedLineitemSize, supplierHashMap, supplierHashMask)
                .prebuiltTask("t1",
                        "hashtable_join_lineitemSupplier",
                        Config.getInstance().getKernelsDir() + "/memory/joinLineitemSupplier.cl",
                        new Object[]{supplierHashMap, updatedLineitemByteArray, updatedLineitemSize, joinLineitemSupplier, supplierHashMask},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{updatedLineitemSize.get(0)})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, joinLineitemSupplier);

        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        insertSupplierTG.snapshot(),
                        joinLineitemSupplierTG.snapshot()
                ).withDevice(device)
        ) {
            tempExecutionPlan.withWarmUp();

            start = System.nanoTime();
            tempExecutionPlan.execute();
            this.executionTime += System.nanoTime() - start;

        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        IntArray joinLineitemOrdersResult = new IntArray(updatedLineitem.size());

        IntArray orderSize = IntArray.fromElements(orders.size());
        int orderHashMapSize = this.smallestGreaterPower2Number(orderSize.get(0));
        IntArray orderHashMask = IntArray.fromElements(2 * orderHashMapSize - 2);
        ByteArray orderHashMap = new ByteArray(orderHashMapSize * 4 * 2);
        orderHashMap.init((byte) 0xff);

        TaskGraph insertOrderTG = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, ordersByteArray, orderSize, orderHashMap, orderHashMask)
                .prebuiltTask("t0",
                        "hashtable_insert_order",
                        Config.getInstance().getKernelsDir() + "/memory/joinLineitemOrder.cl",
                        new Object[]{orderHashMap, ordersByteArray, orderSize, orderHashMask},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{supplierSize.get(0)})
                .transferToHost(DataTransferMode.FIRST_EXECUTION, orderHashMap);

        TaskGraph joinLineitemOrderTG = new TaskGraph("s1")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, updatedLineitemByteArray, updatedLineitemSize, orderHashMap, orderHashMask)
                .prebuiltTask("t1",
                        "hashtable_join_lineitemOrder",
                        Config.getInstance().getKernelsDir() + "/memory/joinLineitemOrder.cl",
                        new Object[]{orderHashMap, updatedLineitemByteArray, updatedLineitemSize, joinLineitemOrdersResult, orderHashMask},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{updatedLineitemSize.get(0)})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, joinLineitemOrdersResult);

        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        insertOrderTG.snapshot(),
                        joinLineitemOrderTG.snapshot()
                ).withDevice(device)
        ) {
            tempExecutionPlan.withWarmUp();

            start = System.nanoTime();
            tempExecutionPlan.execute();
            this.executionTime += System.nanoTime() - start;

        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        FloatArray joinLineitemPartsuppResult = new FloatArray(updatedLineitem.size());

        IntArray partsuppSize = IntArray.fromElements(partsupp.size());
        int partsuppHashMapSize = this.smallestGreaterPower2Number(partsuppSize.get(0));
        IntArray partsuppHashMask = IntArray.fromElements(2 * partsuppHashMapSize - 2);
        ByteArray partsuppHashMap = new ByteArray(partsuppHashMapSize * (8 + 4));
        partsuppHashMap.init((byte) 0xff);

        IntArray positions = new IntArray(partsupp.size());
        TaskGraph insertPartsuppTG = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, partsuppByteArray, partsuppSize, partsuppHashMap, partsuppHashMask)
                .prebuiltTask("t0",
                        "hashtable_insert_partsupp",
                        Config.getInstance().getKernelsDir() + "/memory/joinLineitemPartsupp.cl",
                        new Object[]{partsuppHashMap, partsuppByteArray, partsuppSize, partsuppHashMask, positions},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{partsuppSize.get(0)})
                .transferToHost(DataTransferMode.FIRST_EXECUTION, partsuppHashMap, positions);

        TaskGraph joinLineitemPartsuppTG = new TaskGraph("s1")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, updatedLineitemByteArray, updatedLineitemSize, partsuppHashMap, partsuppHashMask)
                .prebuiltTask("t1",
                        "hashtable_join_lineitemPartsupp",
                        Config.getInstance().getKernelsDir() + "/memory/joinLineitemPartsupp.cl",
                        new Object[]{partsuppHashMap, updatedLineitemByteArray, updatedLineitemSize, joinLineitemPartsuppResult, partsuppHashMask},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{updatedLineitemSize.get(0)})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, joinLineitemPartsuppResult);

//        TaskGraph joinLineitemPartsuppTG = new TaskGraph("s3")
//                .transferToDevice(
//                        DataTransferMode.EVERY_EXECUTION,
//                        updatedLineitemByteArray, partsuppByteArray
//                )
//                .prebuiltTask("t0",
//                        "joinLineitemPartsupp",
//                        Config.getInstance().getKernelsDir() + "/memory/joinLineitemPartsupp.cl",
//                        new Object[]{updatedLineitemByteArray, partsuppByteArray, joinLineitemPartsuppResult},
//                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
//                        device,
//                        new int[]{updatedLineitem.size(), this.partsupp.size()})
//                .transferToHost(DataTransferMode.EVERY_EXECUTION, joinLineitemPartsuppResult);
        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        insertPartsuppTG.snapshot(),
                        joinLineitemPartsuppTG.snapshot()
                ).withDevice(device)
        ) {
            tempExecutionPlan.withWarmUp();

            start = System.nanoTime();
            tempExecutionPlan.execute();
            this.executionTime += System.nanoTime() - start;

        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        System.out.println("Partsupp size: " + partsuppSize.get(0));
        System.out.println("Partsupp hashmap size: " + partsuppHashMapSize);
        System.out.println("Partsupp hash mask: " + partsuppHashMask.get(0));
        for (int i = 0; i < 12 * 3; i++) {
            System.out.println(partsuppHashMap.get(i));
        }

        for (int i = 0; i < 10; i++) {
            System.out.println(positions.get(i));
        }

        LongArray aggregationResult = LongArray.fromElements(0);

        TaskGraph aggregationTG = new TaskGraph("s4")
                .transferToDevice(
                        DataTransferMode.EVERY_EXECUTION,
                        joinLineitemPartsuppResult
                )
                .prebuiltTask("t0",
                        "aggregation",
                        Config.getInstance().getKernelsDir() + "/memory/memory.cl",
                        new Object[]{joinLineitemPartsuppResult, aggregationResult},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{joinLineitemPartsuppResult.getSize()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, aggregationResult);
        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        aggregationTG.snapshot()
                ).withDevice(device)
        ) {
            tempExecutionPlan.withWarmUp();

            start = System.nanoTime();
            tempExecutionPlan.execute();
            this.executionTime += System.nanoTime() - start;

        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        this.results = aggregationResult;
    }


    public List<InternalRow> applyFilter(List<InternalRow> table, ByteArray filterResults) {
        ArrayList<InternalRow> filteredRows = new ArrayList<>();
        for (int i = 0; i < table.size(); i++) {
            if (filterResults.get(i) == 1) {
                filteredRows.add(table.get(i));
            }
        }

        return filteredRows;
    }


    public void run() {
        this.tornadoSetup();
    }


    public void validateFilterPart() {
        int count = 0;

        for (InternalRow row : this.part) {
            if (row.getString(1).contains("green")) {
                count++;
            }
        }

        int tornadoCount = 0;
        for (int i = 0; i < this.filterPartResults.getSize(); i++) {
            tornadoCount += this.filterPartResults.get(i);
        }

        System.out.println("CPU Filter Part result: " + count);
        System.out.println("Tornado Filter Part result: " + tornadoCount);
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
