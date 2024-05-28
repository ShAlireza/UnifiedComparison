package org.fdl.operators.hashmap;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.Config;
import org.fdl.Utils;

import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.TornadoDeviceType;
import uk.ac.manchester.tornado.api.enums.TornadoVMBackendType;
import uk.ac.manchester.tornado.api.exceptions.TornadoExecutionPlanException;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.ArrayList;
import java.util.List;

public class Hashmap {

    private final List<InternalRow> listInput;
    private final StructType schema;
    private final int key;
    private final int capacity;

    private final boolean runCPU;
    private long executionTime;
    private TornadoExecutionPlan executionPlan;

    private ByteArray hashTable;
    private ByteArray queryResults;
    private IntArray positions;
    private IntArray queryDebug;

    public Hashmap(List<InternalRow> listInput, StructType schema, int capacity, int key, boolean runCPU) {
        this.listInput = listInput;
        this.schema = schema;
        this.capacity = capacity;
        this.key = key;
        this.runCPU = runCPU;

        this.tornadoSetup();
    }


    private void tornadoSetup() {
        byte[] byteTable = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.listInput, schema, this.key)
        );

        ByteArray byteTableKeyValues = ByteArray.fromArray(byteTable);
        int n = 1;
        while (n < this.capacity) n *= 2;

        ByteArray hashTable = new ByteArray(n * 2 * 4);
        IntArray positions = new IntArray(this.listInput.size());
        hashTable.init((byte)0xff);

        ByteArray queryResults = ByteArray.fromArray(new byte[] {0, 0, 0, 2, -1, -1, -1, -1, 0, 0, 0, 7, -1, -1, -1, -1});
        IntArray queryDebug = new IntArray(queryResults.getSize() / 8);

        System.out.println("First two rows from byte table:");
        for (int i = 0; i < 8 * 2; i++) {
            if (i % 8 == 0) {
                System.out.println("Row begins");
            }
            System.out.println(byteTable[i]);
        }
        System.out.println("Last two rows from byte table:");
        for (int i = 0; i < 8 * 2; i++) {
            if (i % 8 == 0) {
                System.out.println("Row begins");
            }
            System.out.println(byteTable[byteTable.length - 8 * 2 + i]);
        }

        IntArray numberOfKVs = IntArray.fromElements(this.listInput.size());
        IntArray querySize = IntArray.fromElements(1);

        TornadoDevice device = getDevice();

        TaskGraph insertTaskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, byteTableKeyValues, numberOfKVs, hashTable)
                .prebuiltTask("t0",
                        "gpu_hashtable_insert_spark",
                        Config.getInstance().getKernelsDir() + "/hash.cl",
                        new Object[]{hashTable, byteTableKeyValues, numberOfKVs, positions},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{this.listInput.size()})
                .transferToHost(DataTransferMode.FIRST_EXECUTION, hashTable, positions);

        TaskGraph lookupTaskGraph = new TaskGraph("s1")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, queryResults, querySize, hashTable)
                .prebuiltTask("t1",
                        "gpu_hashtable_lookup_spark",
                        Config.getInstance().getKernelsDir() + "/hash.cl",
                        new Object[]{hashTable, queryResults, querySize, queryDebug},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{queryResults.getSize() / (4 * 2)})
                .transferToHost(DataTransferMode.FIRST_EXECUTION, queryResults, queryDebug);

        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        insertTaskGraph.snapshot(),
                        lookupTaskGraph.snapshot()
                ).withDevice(device)
        ) {
            this.executionPlan = tempExecutionPlan;
        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        this.executionPlan.withWarmUp();
        this.hashTable = hashTable;
        this.queryResults = queryResults;
        this.positions = positions;
        this.queryDebug = queryDebug;
    }

    public void run() {
        long start = System.nanoTime();
        executionPlan.execute();
        executionTime = System.nanoTime() - start;

        System.out.println("Hashtable Size in Bytes: " + this.hashTable.getSize());
        for (int i = 0; i < this.hashTable.getSize(); i++) {
            if (this.hashTable.get(i) != -1) {
                if (i % 8 == 0)
                    System.out.println("KV number: " + i / 8);
                System.out.println(this.hashTable.get(i));
            }
        }

        System.out.println("First positions: ");
        for (int i = 0; i < this.positions.getSize(); i++) {
            System.out.println(positions.get(i));
        }

        System.out.println("Query debug: ");
        for (int i = 0; i < this.queryDebug.getSize(); i++) {
            System.out.println(queryDebug.get(i));
        }

        System.out.println("Query results: ");
        for (int i = 0; i < 8 * 2; i++) {
            System.out.println(this.queryResults.get(i));
        }

    }

    private void validate(long generatedResult) {
        long tempResult = 0;
        for (int i = 0; i < this.listInput.size(); i++) {
           tempResult += this.listInput.get(i).getInt(0);
        }

        if (tempResult == generatedResult) {
            System.out.println(generatedResult + " == " + tempResult);
        } else {
            System.out.println(generatedResult + " != " + tempResult);
        }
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
