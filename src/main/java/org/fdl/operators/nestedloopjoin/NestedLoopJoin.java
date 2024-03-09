package org.fdl.operators.nestedloopjoin;

import org.apache.hadoop.yarn.webapp.hamlet2.Hamlet;
import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.filter.Filter;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.annotations.Parallel;
import uk.ac.manchester.tornado.api.annotations.Reduce;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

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

    public static void tornadoReduceGroupBy(LongArray secondKeys, @Reduce IntArray results) {
        for (@Parallel int i = 0; i < secondKeys.getSize(); i++) {
//            results.set(0, results.get(0) + secondKeys.get(i));
            results.set((int)secondKeys.get(i), results.get((int)secondKeys.get(i)) + 1);
        }
    }

    public static void reductionAddFloats(FloatArray input, @Reduce FloatArray result, int index) {
//        result.set(index, 0);
        for (@Parallel int i = 0; i < input.getSize(); i++) {
            result.set(1, result.get(1) + input.get(i));
//            result.set(i % 2, result.get(i % 2) + input.get(i));
        }
    }

    public static void addVectors(int[] a, int[] b, int[] c, int size) {
        for (@Parallel int i = 0; i < size; i++) {
            c[i] = a[i] + b[i];
        }
    }

//    public static void tornadoReduceGroupByKernel(LongArray secondKeys, IntArray results, int localSize, )

    public static void reductionAddInts(IntArray input, @Reduce IntArray result) {
        for (@Parallel int i = 0; i < input.getSize(); i++) {
            result.set(0, result.get(0) + input.get(i));
        }
    }

    public static void reductionKernelContext(KernelContext context, LongArray secondKeys, IntArray results) {
        int globalIdx = context.globalIdx;
        int localIdx = context.localIdx;
//        int localGroupSize = context.localGroupSizeX;
//        int groupId = context.groupIdx;

        long[] localResults = context.allocateLongLocalArray(1000);

        context.localBarrier();
        localResults[(int)secondKeys.get(globalIdx)] = localResults[(int)secondKeys.get(globalIdx)] + 1;
//        TornadoVMIntrinsics.atomic_add()

        context.globalBarrier();
        if (localIdx == 0) {
            for (int i = 0; i < 1000; i++) {
                results.set(i, results.get(i) + (int)localResults[i]);
            }
        }

    }

    public static void tornadoPartitionedJoin(LongArray firstKey, LongArray secondKeys, ByteArray bitmap) {
        for (@Parallel int i = 0; i < secondKeys.getSize(); i++) {
            if (firstKey.get(0) == secondKeys.get(i)) {
                bitmap.set(i, (byte) 1);
            } else {
                bitmap.set(i, (byte) 0);
            }
        }
    }

    @Override
    public void run() {
        threadName = Thread.currentThread().getName();
        long start = System.nanoTime();
        this.join();
        executionTime = System.nanoTime() - start;
    }

    public void tornadoPartitionedSetup() {
        firstKeys.set(0, this.firstTable.get(0).getLong(this.firstKey));
        LongArray secondKeys = new LongArray(this.secondTable.size());
        ByteArray bitmap = new ByteArray(secondTable.size());

        long start = System.nanoTime();
        for (int i = 0; i < secondTable.size(); i++) {
            secondKeys.set(i, secondTable.get(i).getLong(this.secondKey));
        }
        long end = System.nanoTime();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, firstKeys)
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, secondKeys)
                .task("t0", NestedLoopJoin::tornadoPartitionedJoin, firstKeys, secondKeys, bitmap)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, bitmap);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();

        executionPlan = new TornadoExecutionPlan(immutableTaskGraph);

        this.tornadoDataGenerationTime = (end - start);
//        this.tornadoJoinResults = bitmap;

        executionPlan.withWarmUp();
        executionPlan.execute();
    }

    private List<Integer> getJoinResultsOrderKeyMap(String filename) {
        List<Integer> numbers = new ArrayList<>();

        try (BufferedReader reader = new BufferedReader(new FileReader(filename))) {
            String line;
            while ((line = reader.readLine()) != null) {
                numbers.add(Integer.parseInt(line));
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
        return numbers;
    }

    public void tornadoSetup() {
        LongArray firstKeys = new LongArray(this.firstTable.size());
        IntArray secondKeys = new IntArray(10000);
        IntArray orderKeyColumn = new IntArray(this.secondTable.size());

        IntArray groupByResults = new IntArray(10000);

        long start = System.nanoTime();
        for (int i = 0; i < firstTable.size(); i++) {
            firstKeys.set(i, firstTable.get(i).getLong(this.firstKey));
        }
        for (int i = 0; i < secondTable.size(); i++) {
//            secondKeys.set(i, secondTable.get(i).getLong(this.secondKey));
            orderKeyColumn.set(i, secondTable.get(i).getInt(0));
        }
        for (int i = 0; i < secondKeys.getSize(); i++) {
            secondKeys.set(i, 1);
        }

        for (int i = 0; i < groupByResults.getSize(); i++) {
            groupByResults.set(i, 0);
        }
        long end = System.nanoTime();

        int size = 1000;
        int[] a = new int[size];
        int[] b = new int[size];
        int[] c = new int[size];

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, a, b)
                .task("t0", NestedLoopJoin::addVectors, a, b, c, size)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, c);
//        TaskGraph taskGraph = new TaskGraph("S0")
//                .transferToDevice(DataTransferMode.FIRST_EXECUTION, secondKeys)
//                .prebuiltTask("t0",
//                        "reduce",
//                        "/root/Exercises-Solutions/Solutions/Reduce/Cpp/reduce.cl",
//                        new Object[] {secondKeys, groupByResults},
//                        new Access[] {Access.READ_ONLY, Access.READ_WRITE},
//                        TornadoRuntime.getTornadoRuntime().getDriver(0).getDevice(0),
//                        new int[] {10000, 0, 0})
//                .transferToHost(DataTransferMode.EVERY_EXECUTION, groupByResults);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();
        executionPlan = new TornadoExecutionPlan(immutableTaskGraph);

        this.tornadoDataGenerationTime = (end - start);
//        this.tornadoJoinResults = orderKeyOut;

        executionPlan.withWarmUp();
        executionPlan.execute();

        for (int i = 0; i < size; i++) {
            System.out.println(c[i]);
        }

//        for (int i = 0; i < groupByResults.getSize(); i++) {
//            if (groupByResults.get(i) > 0)
//                System.out.println(groupByResults.get(i));
//        }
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
