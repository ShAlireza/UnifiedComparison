package org.fdl.operators.nestedloopjoin;

import org.apache.arrow.flatbuf.Int;
import org.apache.hadoop.yarn.webapp.hamlet2.Hamlet;
import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.filter.Filter;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.annotations.Parallel;
import uk.ac.manchester.tornado.api.annotations.Reduce;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.ProfilerMode;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import javax.xml.crypto.Data;
import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class NestedLoopJoin implements Runnable {

    private final List<InternalRow> firstTable;
    private final List<InternalRow> secondTable;
    private final int firstKey;
    private final int secondKey;
    private final LongArray firstKeys = new LongArray(1);
    private ArrayList<InternalRow> joinedTable;
    private IntArray tornadoJoinResults;
    private long executionTime = 0;
    private String threadName;
    private long tornadoDataGenerationTime = 0;
    private final boolean runCPU;
    private TornadoExecutionPlan executionPlan;


    public NestedLoopJoin(List<InternalRow> firstTable, List<InternalRow> secondTable, int firstKey, int secondKey,
                          boolean runCPU) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;
        this.firstKey = firstKey;
        this.secondKey = secondKey;
        this.joinedTable = new ArrayList<>();
        this.runCPU = runCPU;
        if (!runCPU) {
            tornadoSetup();
        }
    }

    public static void tornadoJoin(LongArray firstKeys, LongArray secondKeys, IntArray orderKeyColumn,
                                   LongArray suppKeyOut, IntArray orderKeyOut, IntArray joinMapping
    ) {
        for (@Parallel int i = 0; i < firstKeys.getSize(); i++) {
            long key1 = firstKeys.get(i);
            for (@Parallel int j = 0; j < secondKeys.getSize(); j++) {
                if (key1 == secondKeys.get(j)) {
                    suppKeyOut.set(joinMapping.get(orderKeyColumn.get(j)), key1);
                    orderKeyOut.set(joinMapping.get(orderKeyColumn.get(j)), orderKeyColumn.get(j));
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


    public static void reductionAddInts(IntArray input, @Reduce IntArray result) {
        for (@Parallel int i = 0; i < input.getSize(); i++) {
            result.set(0, result.get(0) + input.get(i));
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

    @Override
    public void run() {
        threadName = Thread.currentThread().getName();
        long start = System.nanoTime();
        this.join();
        executionTime = System.nanoTime() - start;
    }

    public void tornadoSetup() {
        IntArray firstKeys = new IntArray(this.firstTable.size());
        IntArray secondKeys = new IntArray(this.secondTable.size());
        IntArray orderKeyColumn = new IntArray(this.secondTable.size());

        IntArray reduceGroupByResults = new IntArray(10001);
        IntArray mapGroupByResults = new IntArray(firstTable.size());
        IntArray result = IntArray.fromElements(0);

        long start = System.nanoTime();
        for (int i = 0; i < firstTable.size(); i++) {
            firstKeys.set(i, (int)firstTable.get(i).getLong(this.firstKey));
        }
        for (int i = 0; i < secondTable.size(); i++) {
            secondKeys.set(i, (int)secondTable.get(i).getLong(this.secondKey));
            orderKeyColumn.set(i, secondTable.get(i).getInt(0));
        }

        for (int i = 0; i < reduceGroupByResults.getSize(); i++) {
            reduceGroupByResults.set(i, 0);
        }
        long end = System.nanoTime();

        WorkerGrid worker = new WorkerGrid1D(firstTable.size());
        GridScheduler gridScheduler = new GridScheduler("s0.t2", worker);
        KernelContext context = new KernelContext();

//        TaskGraph taskGraph = new TaskGraph("s0")
//                .transferToDevice(DataTransferMode.EVERY_EXECUTION, secondKeys)
//                .task("t0", NestedLoopJoin::reductionKernelContext, context, secondKeys, reduceGroupByResults)
//                .transferToHost(DataTransferMode.EVERY_EXECUTION, reduceGroupByResults);
        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, secondKeys)
                .prebuiltTask("t0",
                        "reduceGroupBy",
                        "/root/Ported-Spark/reduce.cl",
                        new Object[] {secondKeys, reduceGroupByResults},
                        new Access[] {Access.READ_WRITE, Access.READ_WRITE},
                        TornadoRuntime.getTornadoRuntime().getDriver(0).getDevice(0),
                        new int[] {secondKeys.getSize()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, reduceGroupByResults)
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, firstKeys)
                .task("t1", NestedLoopJoin::mapGroupBy, firstKeys, reduceGroupByResults, mapGroupByResults)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, mapGroupByResults)
                .task("t2", NestedLoopJoin::reduceAddIntsKernelContext, context, mapGroupByResults, result)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, result);

//        TaskGraph taskGraph2 = new TaskGraph("s1")
//                .transferToDevice(DataTransferMode.EVERY_EXECUTION, mapGroupByResults)
//                .task("t0", NestedLoopJoin::reductionAddInts, mapGroupByResults, result)
//                .transferToHost(DataTransferMode.EVERY_EXECUTION, result);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();
        executionPlan = new TornadoExecutionPlan(immutableTaskGraph);

//        ImmutableTaskGraph immutableTaskGraph2 = taskGraph2.snapshot();
//        TornadoExecutionPlan executionPlan2 = new TornadoExecutionPlan(immutableTaskGraph2);

        this.tornadoDataGenerationTime = (end - start);
//        this.tornadoJoinResults = orderKeyOut;

        executionPlan.withWarmUp();
        executionPlan.withGridScheduler(gridScheduler).execute();

//        executionPlan2.withWarmUp();
//        executionPlan2.execute();

        for (int i = 0; i < mapGroupByResults.getSize(); i++) {
            if (mapGroupByResults.get(i) > 0)
                System.out.println("i: " + i + " value: " + mapGroupByResults.get(i));
        }
        System.out.println("Final result: " + result.get(0));
    }

    public void runTornadoJoin() {
        long s = System.nanoTime();
        executionPlan.execute();
        long e = System.nanoTime();

//        for (int i = 0; i < this.tornadoJoinResults.getSize(); i++) {
//            if (tornadoJoinResults.get(i) == 1) {
//                this.joinedTable.add(this.secondTable.get(i % this.secondTable.size()));
//            }
//            this.joinedTable

//        }

        this.executionTime = (e - s);
    }

    public void runTornadoPartitionedJoin() {
        for (InternalRow row : this.firstTable) {
            firstKeys.set(0, row.getLong(firstKey));
            long s = System.nanoTime();
            executionPlan.execute();
            long e = System.nanoTime();
            this.executionTime += (e - s);

            for (int j = 0; j < this.secondTable.size(); j++) {
                if (tornadoJoinResults.get(j) == 1) {
                    this.joinedTable.add(this.secondTable.get(j));
                }
            }
        }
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

    public List<InternalRow> getJoinedTable() {
        return joinedTable;
    }

    public long getTornadoDataGenerationTime() {
        return tornadoDataGenerationTime;
    }

    public long getExecutionTime() {
        return executionTime;
    }

    public String getThreadName() {
        return threadName;
    }

    public IntArray getTornadoJoinResults() {
        return tornadoJoinResults;
    }
}
