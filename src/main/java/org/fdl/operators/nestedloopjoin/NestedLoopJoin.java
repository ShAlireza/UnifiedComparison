package org.fdl.operators.nestedloopjoin;

import org.apache.spark.sql.catalyst.InternalRow;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.annotations.Parallel;
import uk.ac.manchester.tornado.api.annotations.Reduce;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.util.ArrayList;
import java.util.List;

public class NestedLoopJoin {

    private final List<InternalRow> firstTable;
    private final List<InternalRow> secondTable;
    private final int firstKey;
    private final int secondKey;
    private ArrayList<InternalRow> joinedTable;
    private long executionTime = 0;
    private long tornadoDataGenerationTime = 0;
    private final boolean runCPU;
    private IntArray result;
    private TornadoExecutionPlan executionPlan;


    public NestedLoopJoin(List<InternalRow> firstTable, List<InternalRow> secondTable, int firstKey, int secondKey,
                          boolean runCPU) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;
        this.firstKey = firstKey;
        this.secondKey = secondKey;
        this.joinedTable = new ArrayList<>();
        this.runCPU = runCPU;
        this.tornadoSetup();
    }

    public static void tornadoJoin(IntArray firstKeys, IntArray secondKeys, IntArray result) {
        for (@Parallel int i = 0; i < firstKeys.getSize(); i++) {
            long key1 = firstKeys.get(i);
            for (@Parallel int j = 0; j < secondKeys.getSize(); j++) {
                if (key1 == secondKeys.get(j)) {
                    result.set(0, result.get(0) + 1);
                }
            }
        }
    }

    public static void reductionKernelContext(KernelContext context, IntArray secondKeys, IntArray results) {
        int globalIdx = context.globalIdx;
        int localIdx = context.localIdx;

        int[] localResults = context.allocateIntLocalArray(1000);
        for (int i = 0; i < 1000; i++) {
            localResults[i] = 0;
        }

        context.localBarrier();
        localResults[secondKeys.get(globalIdx)] = localResults[secondKeys.get(globalIdx)] + 1;

        context.globalBarrier();
        if (localIdx == 0) {
            for (int i = 0; i < 1000; i++) {
                results.set(i, results.get(i) + localResults[i]);
            }
        }
    }

    public static void mapGroupBy(IntArray firstKeys, IntArray reduceResults, IntArray mapResults) {
        for (@Parallel int i = 0; i < firstKeys.getSize(); i++) {
            int key = firstKeys.get(i);
            int value = reduceResults.get(key);

            mapResults.set(i, value);
        }
    }

    public static void reduceAddIntsKernelContext(KernelContext context, IntArray a, IntArray b) {
        int localIdx = context.localIdx;
        int localGroupSize = context.localGroupSizeX;
        int groupID = context.groupIdx; // Expose Group ID
        int id = localGroupSize * groupID + localIdx;

        for (int stride = (localGroupSize / 2); stride > 0; stride /= 2) {
            context.localBarrier();
            if (localIdx < stride) {
                a.set(id, a.get(id) + a.get(id + stride));
            }
        }
        if (localIdx == 0) {
            b.set(groupID, a.get(localIdx));
        }
    }

    public void tornadoSetup() {
        IntArray firstKeys = new IntArray(this.firstTable.size());
        IntArray secondKeys = new IntArray(this.secondTable.size());

        IntArray result = IntArray.fromElements(0);

        long start = System.nanoTime();
        for (int i = 0; i < firstTable.size(); i++) {
            firstKeys.set(i, (int)firstTable.get(i).getLong(this.firstKey));
        }
        for (int i = 0; i < secondTable.size(); i++) {
            secondKeys.set(i, (int)secondTable.get(i).getLong(this.secondKey));
        }

        long end = System.nanoTime();

        TornadoDevice device = TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(0);
        if (this.runCPU) {
            device = TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(1);
        }

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, secondKeys)
                .prebuiltTask("t0",
                        "tornadoJoin",
                        "/root/Ported-Spark/kernels/nestedloopjoin.cl",
                        new Object[] {firstKeys, secondKeys, result},
                        new Access[] {Access.READ_ONLY, Access.READ_ONLY, Access.READ_WRITE},
                        device,
                        new int[] {secondKeys.getSize(), firstKeys.getSize()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, result);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();

        executionPlan = new TornadoExecutionPlan(immutableTaskGraph);

        this.tornadoDataGenerationTime = (end - start);

        executionPlan.withWarmUp();
        executionPlan.execute();

        this.result = result;
    }

    public void run() {
        long s = System.nanoTime();
        executionPlan.execute();
        long e = System.nanoTime();

        System.out.println("Final result: " + result.get(0));
        this.executionTime = (e - s);
    }

    public void join() {
        for (InternalRow row1 : this.firstTable) {
            long key1 = row1.getLong(this.firstKey);
            for (InternalRow row2 : this.secondTable) {
                long key2 = row2.getLong(this.secondKey);
                if (key1 == key2) {
                    this.joinedTable.add(row2);
                }
            }
        }
    }

    public long getTornadoDataGenerationTime() {
        return tornadoDataGenerationTime;
    }

    public long getExecutionTime() {
        return executionTime;
    }
}
