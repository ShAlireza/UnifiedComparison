package org.fdl.operators.nestedloopjoin;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.Operator;
import org.jetbrains.annotations.NotNull;
import scala.Int;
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
import java.util.Iterator;
import java.util.List;

public class NestedLoopJoin extends Operator {

    private final List<InternalRow> firstTable;
    private final List<InternalRow> secondTable;
    private final int firstKey;
    private final int secondKey;
    private ArrayList<InternalRow> joinedTable;
    private long executionTime = 0;
    private long tornadoDataGenerationTime = 0;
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

    public static void tornadoJoin(IntArray firstKeys, IntArray secondKeys, IntArray firstSize, IntArray secondSize,
                                   IntArray result) {
        for (@Parallel int i = 0; i < firstSize.get(0); i++) {
            long key1 = firstKeys.get(i);
            for (@Parallel int j = 0; j < secondSize.get(0); j++) {
                if (key1 == secondKeys.get(j)) {
                    result.set(0, result.get(0) + 1);
                }
            }
        }
    }

    public void tornadoSetup() {
        long start = System.nanoTime();
        IntArray firstKeys = new IntArray(this.firstTable.size());
        IntArray secondKeys = new IntArray(this.secondTable.size());

        IntArray firstSize = IntArray.fromElements(this.firstTable.size());
        IntArray secondSize = IntArray.fromElements(this.secondTable.size());

        IntArray result = IntArray.fromElements(0);

        for (int i = 0; i < firstTable.size(); i++) {
            firstKeys.set(i, firstTable.get(i).getInt(this.firstKey));
        }
        for (int i = 0; i < secondTable.size(); i++) {
            secondKeys.set(i, secondTable.get(i).getInt(this.secondKey));
        }

        long end = System.nanoTime();

        TornadoDevice device = this.getDevice();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, firstKeys, secondKeys, firstSize, secondSize)
                .task("t0", NestedLoopJoin::tornadoJoin, firstKeys, secondKeys, firstSize, secondSize, result)
//                .prebuiltTask("t0",
//                        "tornadoJoin",
//                        "/root/Ported-Spark/kernels/nestedloopjoin.cl",
//                        new Object[] {firstKeys, secondKeys, result},
//                        new Access[] {Access.READ_ONLY, Access.READ_ONLY, Access.READ_WRITE},
//                        device,
//                        new int[] {secondKeys.getSize(), firstKeys.getSize()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, result);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();

        executionPlan = new TornadoExecutionPlan(immutableTaskGraph);

        this.tornadoDataGenerationTime = (end - start);

        executionPlan.withWarmUp();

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
            long key1 = row1.getInt(this.firstKey);
            for (InternalRow row2 : this.secondTable) {
                long key2 = row2.getInt(this.secondKey);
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

    @NotNull
    @Override
    public Iterator<InternalRow> iterator() {
        return null;
    }
}
