package org.fdl.operators.nestedloopjoin;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.filter.Filter;
import uk.ac.manchester.tornado.api.ImmutableTaskGraph;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.annotations.Parallel;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class NestedLoopJoin implements Runnable {

    private final List<InternalRow> firstTable;
    private final List<InternalRow> secondTable;
    private final int firstKey;
    private final int secondKey;
    private ArrayList<InternalRow> joinedTable;
    private ByteArray tornadoJoinResults;
    private long executionTime = 0;
    private long tornadoDataGenerationTime = 0;
    private final boolean runCPU;


    public NestedLoopJoin(List<InternalRow> firstTable, List<InternalRow> secondTable, int firstKey, int secondKey,
                          boolean runCPU) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;
        this.firstKey = firstKey;
        this.secondKey = secondKey;
        this.joinedTable = new ArrayList<>();
        this.runCPU = runCPU;
    }

    public static void tornadoJoin(LongArray firstKeys, LongArray secondKeys, ByteArray bitmap) {
        for (@Parallel int i = 0; i < firstKeys.getSize(); i++) {
            long key1 = firstKeys.get(i);
            for (@Parallel int j = 0; j < secondKeys.getSize(); j++) {
                if (key1 == secondKeys.get(j)) {
                    bitmap.set(i * secondKeys.getSize() + j, (byte)1);
                } else {
                    bitmap.set(i * secondKeys.getSize() + j, (byte)0);
                }
            }
        }
    }

    @Override
    public void run() {
        this.join();
    }

    public void runTornadoJoin() {
        LongArray firstKeys = new LongArray(this.firstTable.size());
        LongArray secondKeys = new LongArray(this.secondTable.size());
        ByteArray bitmap = new ByteArray(this.firstTable.size() * secondTable.size());

        long start = System.nanoTime();
        for (int i = 0; i < firstTable.size(); i++) {
            firstKeys.set(i, firstTable.get(i).getLong(this.firstKey));
        }
        for (int i = 0; i < secondTable.size(); i++) {
            secondKeys.set(i, secondTable.get(i).getLong(this.secondKey));
        }
        long end = System.nanoTime();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, firstKeys, secondKeys)
                .task("t0", NestedLoopJoin::tornadoJoin, firstKeys, secondKeys, bitmap)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, bitmap);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();
        TornadoExecutionPlan executionPlan = new TornadoExecutionPlan(immutableTaskGraph);

        executionPlan.withWarmUp();
        executionPlan.execute();

        long s = System.nanoTime();
        executionPlan.execute();
        long e = System.nanoTime();
        System.out.println(Arrays.toString(firstKeys.toHeapArray()));
        System.out.println(Arrays.toString(secondKeys.toHeapArray()));
        System.out.println(Arrays.toString(bitmap.toHeapArray()));

        for (int i = 0; i < bitmap.getSize(); i++) {
            if (bitmap.get(i) == 1) {
                this.joinedTable.add(this.secondTable.get(i % this.secondTable.size()));
            }
        }

        this.tornadoJoinResults = bitmap;
        this.tornadoDataGenerationTime = (end - start);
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

    public List<InternalRow> getJoinedTable() {
        return joinedTable;
    }

    public long getTornadoDataGenerationTime() {
        return tornadoDataGenerationTime;
    }

    public long getExecutionTime() {
        return executionTime;
    }
}
