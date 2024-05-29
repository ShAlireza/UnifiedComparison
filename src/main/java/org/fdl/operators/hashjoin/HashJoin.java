package org.fdl.operators.hashjoin;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.Config;
import org.fdl.Utils;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.TornadoDeviceType;
import uk.ac.manchester.tornado.api.enums.TornadoVMBackendType;
import uk.ac.manchester.tornado.api.exceptions.TornadoExecutionPlanException;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.List;

public class HashJoin {

    private final List<InternalRow> firstTable;
    private final List<InternalRow> secondTable;
    private final StructType firstTableSchema;
    private final StructType secondTableSchema;
    private final int firstTableKey;
    private final int secondTableKey;
    private final int hashmapCapacity;

    private final boolean runCPU;
    private long executionTime;
    private TornadoExecutionPlan executionPlan;
    private IntArray queryResults;


    public HashJoin(
            List<InternalRow> firstTable,
            List<InternalRow> secondTable,
            StructType firstTableSchema,
            StructType secondTableSchema,
            int firstTableKey,
            int secondTableKey,
            int hashmapCapacity,
            boolean runCPU
    ) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;

        this.firstTableSchema = firstTableSchema;
        this.secondTableSchema = secondTableSchema;

        this.firstTableKey = firstTableKey;
        this.secondTableKey = secondTableKey;

        this.hashmapCapacity = hashmapCapacity;

        this.runCPU = runCPU;

        this.tornadoSetup();
    }


    private void tornadoSetup() {
        byte[] firstTableBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.firstTable, firstTableSchema, this.firstTableKey)
        );

        byte[] secondTableBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.secondTable, secondTableSchema, this.secondTableKey)
        );

        ByteArray firstTableByteKeyValues = ByteArray.fromArray(firstTableBytes);
        ByteArray secondTableByteKeyValues = ByteArray.fromArray(secondTableBytes);
        int n = 1;
        while (n < this.hashmapCapacity) n *= 2;


        ByteArray hashTable = new ByteArray(n * 4 * 2);
        hashTable.init((byte) 0xff);


        IntArray firstTableSize = IntArray.fromElements(this.firstTable.size());
        IntArray secondTableSize = IntArray.fromElements(this.secondTable.size());

        IntArray queryResults = IntArray.fromElements(0, 0);

        TornadoDevice device = getDevice();

        TaskGraph insertTaskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, firstTableByteKeyValues, firstTableSize, hashTable)
                .prebuiltTask("t0",
                        "gpu_hashtable_insert_spark",
                        Config.getInstance().getKernelsDir() + "/hash.cl",
                        new Object[]{hashTable, firstTableByteKeyValues, firstTableSize},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{this.firstTable.size()})
                .transferToHost(DataTransferMode.FIRST_EXECUTION, hashTable);

        TaskGraph joinTaskGraph = new TaskGraph("s1")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, secondTableByteKeyValues, secondTableSize, hashTable)
                .prebuiltTask("t1",
                        "gpu_hashtable_join_spark",
                        Config.getInstance().getKernelsDir() + "/hash.cl",
                        new Object[]{hashTable, secondTableByteKeyValues, secondTableSize, queryResults},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{this.secondTable.size()})
                .transferToHost(DataTransferMode.FIRST_EXECUTION, queryResults);

        TaskGraph unifiedTaskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, firstTableByteKeyValues, firstTableSize,
                        secondTableByteKeyValues, secondTableSize, hashTable)
                .prebuiltTask("t0",
                        "gpu_hash_unified_join_spark",
                        Config.getInstance().getKernelsDir() + "/hash.cl",
                        new Object[]{hashTable, firstTableByteKeyValues, secondTableByteKeyValues, firstTableSize, secondTableSize, queryResults},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{this.secondTable.size()})
                .transferToHost(DataTransferMode.FIRST_EXECUTION, queryResults);


        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
//                        insertTaskGraph.snapshot(),
//                        joinTaskGraph.snapshot()
                        unifiedTaskGraph.snapshot()
                ).withDevice(device)
        ) {
            this.executionPlan = tempExecutionPlan;
        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        this.executionPlan.withWarmUp();
        this.queryResults = queryResults;
    }

    public void run() {
        long start = System.nanoTime();
        executionPlan.execute();
        executionTime = System.nanoTime() - start;

        System.out.println("Query results: ");
        System.out.println(this.queryResults.get(0) + " " + this.queryResults.get(1));
    }

    private TornadoDevice getDevice() {
        TornadoDevice device = null;
        TornadoDeviceType deviceType = this.runCPU ? TornadoDeviceType.CPU : TornadoDeviceType.GPU;
        System.out.println("runCPU: " + this.runCPU);
        System.out.println(deviceType);
        try {
            device = Utils.getDevice(
                    TornadoRuntime.getTornadoRuntime(),
                    TornadoVMBackendType.OPENCL,
                    deviceType
            );
        } catch (Exception e) {
            e.printStackTrace();
            System.exit(1);
        }
        System.out.println("---- Device Info ----");
        System.out.println("Device Name: " + device.getDeviceName());
        System.out.println("Device Type: " + device.getDeviceType());

        return device;
    }

    public long getExecutionTime() {
        return executionTime;
    }
}
